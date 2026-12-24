//! All 8 job executors plus in-place item resume for `TaskManager`.
//!
//! Semantic port of the executor methods in `backend/app/engine/task_manager.py`.

use std::collections::hash_map::Entry;
use std::collections::{BTreeSet, HashMap, HashSet, VecDeque};
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures_util::StreamExt;
use serde_json::{Map, Value, json};
use tokio::sync::Semaphore;

use crate::config::RuntimeSettings;
use crate::db::repo::{
    BaselineCandidateQuery, BaselineMetadataUpdate, JobItemInput, VideoUpsert, normalize_site,
};
use crate::error::is_sqlite_integrity_error;
use crate::parsers::client::TaskHttpContext;
use crate::parsers::pornhub::list_scanner::{
    ListedVideo, OnCanonicalTargetCallback, OnErrorCallback, OnPageCallback,
    OnPageProgressCallback, OnPagesDiscoveredCallback, OnProfileCallback,
    OnSubscribeActionCallback, ScanListOptions, build_target_list_url, parse_page_specs,
    scan_list_pages,
};
use crate::parsers::pornhub::target::{SubscribeAction, resolve_target_type};
use crate::parsers::pornhub::video::{
    DetailFetchOptions, VideoDetail, build_video_page_url, collect_video_urls,
    extract_viewkey_from_url, fetch_single_video_detail, fetch_video_details_batch,
    safe_video_page_url,
};
use crate::parsers::xhamster::profile::{XhFirstPages, resolve_xhamster_target_with_profile};
use crate::parsers::xhamster::url::{
    build_xhamster_short_page_url, detect_site_from_url, is_xhamster_short_url, is_xhamster_url,
};
use crate::services::downloader::{ProbeDownloadOptions, probe_download_size};
use crate::services::filename::normalized_quality;
use crate::services::hls::is_hls_url;
use crate::services::notifier::{build_auto_update_report, send_serverchan};

use super::helpers::{
    LocalFileError, PendingParseSpec, effective_auto_upload, existing_local_file,
    expected_file_size, format_export_lines, item_key, item_site, json_bool, json_i64, json_str,
    parse_string_list, quality_set, retry_checkpoint, split_csv_set, target_folder_name,
};
use super::pipeline::{OnDetailParsedCallback, PipelineOptions};
use super::{SiteAuthState, TaskManager};

type ScanIdentity = Arc<Mutex<(String, String)>>;
type ResumeItems = (
    Vec<i64>,
    HashMap<i64, PendingParseSpec>,
    HashMap<i64, Option<BTreeSet<String>>>,
);

#[derive(Default)]
struct ResumeQualities {
    explicit: bool,
    default: Option<BTreeSet<String>>,
    by_target: HashMap<(String, String, String), BTreeSet<String>>,
    by_user: HashMap<(String, String), BTreeSet<String>>,
}

impl ResumeQualities {
    async fn load(
        mgr: &TaskManager,
        params: &Map<String, Value>,
        settings: &RuntimeSettings,
    ) -> anyhow::Result<Self> {
        let mut result = Self {
            explicit: params.get("quality").is_some_and(|value| !value.is_null()),
            default: TaskManager::resolve_requested_qualities(params, settings),
            ..Self::default()
        };
        if result.explicit {
            return Ok(result);
        }
        for target in mgr.repo().list_targets().await? {
            let Some(q) = quality_set(Some(json_str(&target, "preferred_quality"))) else {
                continue;
            };
            let site = normalize_site(json_str(&target, "site"));
            let user = json_str(&target, "username").trim().to_lowercase();
            let kind = json_str(&target, "target_type").trim().to_lowercase();
            if kind == "liked" || (site == "xhamster" && kind == "favorites") {
                for name in [format!("my_{kind}"), "_currentuser_".to_owned()] {
                    result
                        .by_target
                        .insert((site.clone(), name, kind.clone()), q.clone());
                }
            } else if kind != "favorites" {
                result
                    .by_user
                    .entry((site.clone(), user.clone()))
                    .or_insert_with(|| q.clone());
            }
            result.by_target.insert((site, user, kind), q);
        }
        Ok(result)
    }

    fn resolve(
        &self,
        site: &str,
        user: &str,
        kind: &str,
        previous: &str,
        verified: bool,
    ) -> Option<BTreeSet<String>> {
        let prior = normalized_quality(previous);
        if verified && !prior.is_empty() {
            return Some(BTreeSet::from([prior]));
        }
        if self.explicit {
            return self.default.clone();
        }
        let user = user.trim().to_lowercase();
        let kind = kind.trim().to_lowercase();
        let fallback = if matches!(kind.as_str(), "liked" | "favorites") {
            None
        } else {
            self.by_user.get(&(site.to_owned(), user.clone()))
        };
        self.by_target
            .get(&(site.to_owned(), user, kind))
            .or(fallback)
            .cloned()
            .or_else(|| self.default.clone())
            .or_else(|| quality_set(Some(&prior)))
    }
}

#[derive(Default)]
struct ExportResults {
    urls: Vec<String>,
    seen: HashSet<String>,
    failures: HashMap<String, (usize, String)>,
}

impl ExportResults {
    fn record(&mut self, detail: &VideoDetail) {
        if detail.filtered_out || detail.error.as_deref() == Some("操作已取消") {
            return;
        }
        let key = item_key(&detail.viewkey, &detail.page_url);
        if self.seen.contains(&key) {
            return;
        }
        if detail.error.is_some()
            || detail.viewkey.is_empty()
            || detail
                .download_url
                .as_deref()
                .is_none_or(|url| url.trim().is_empty())
        {
            let order = self.failures.len() + self.seen.len();
            self.failures.entry(key).or_insert_with(|| {
                let reason = detail
                    .error
                    .clone()
                    .unwrap_or_else(|| "缺少视频或媒体信息".to_owned());
                (order, reason)
            });
            return;
        }
        self.failures.remove(&key);
        self.seen.insert(key);
        let site = detect_site_from_url(Some(if detail.page_url.is_empty() {
            &detail.referer_url
        } else {
            &detail.page_url
        }));
        let url = if is_xhamster_short_url(Some(&detail.page_url)) {
            safe_video_page_url(Some(&detail.page_url), site, &detail.viewkey)
        } else {
            build_video_page_url(site, &detail.viewkey)
        };
        self.urls.push(url);
    }
}

fn check_notification(
    notes: &[String],
    checked: usize,
    errors: usize,
    notify_if_empty: bool,
) -> Option<(&'static str, String)> {
    if !notes.is_empty() {
        return Some(("PH-DL 更新检查汇总", notes.join("\n\n---\n\n")));
    }
    (checked > 0 && errors == 0 && notify_if_empty).then(|| {
        (
            "PH-DL 更新检查：无新内容",
            format!("本次共检查 {checked} 个目标，均无更新。"),
        )
    })
}

/// Priority tiers used when several targets yield a candidate for the same
/// `(site, viewkey)`: a downloadable candidate always wins over a retryable
/// parse failure, which in turn wins over a quality/keyword filtered skip.
const PRIORITY_DOWNLOADABLE: u8 = 0;
const PRIORITY_RETRYABLE: u8 = 1;
const PRIORITY_FILTERED: u8 = 2;

fn is_downloadable_detail(detail: &VideoDetail) -> bool {
    !detail.filtered_out
        && !detail.viewkey.is_empty()
        && detail.error.is_none()
        && detail
            .download_url
            .as_deref()
            .is_some_and(|url| !url.trim().is_empty())
}

fn detail_priority(detail: &VideoDetail) -> u8 {
    if detail.filtered_out {
        PRIORITY_FILTERED
    } else if is_downloadable_detail(detail) {
        PRIORITY_DOWNLOADABLE
    } else {
        PRIORITY_RETRYABLE
    }
}

fn historical_item_priority(row: &Map<String, Value>) -> u8 {
    match json_str(row, "status") {
        "skipped" => PRIORITY_FILTERED,
        "failed" => PRIORITY_RETRYABLE,
        _ => PRIORITY_DOWNLOADABLE,
    }
}

/// Lightweight index entry for an existing job item of a rescan job.
struct HistoricalJobItem {
    id: i64,
    priority: u8,
    site: String,
}

struct UpdateTargetOutcome {
    target_id: i64,
    site: String,
    orig_default_uploader: String,
    default_uploader: String,
    orig_utype: String,
    utype: String,
    uname: String,
    display: String,
    qual_set: Option<BTreeSet<String>>,
    candidates: Vec<VideoDetail>,
    errors: Vec<String>,
    auth_error: Option<String>,
    has_gap: bool,
}

struct CandidateOwner {
    outcome: usize,
    candidate: usize,
    rank: (u8, i64, i64, i64, usize),
}

/// Build the job item spec for a parsed detail, shared by normal item creation
/// and by rescan upgrades of previously skipped historical items.
fn build_job_item_input(
    detail: &VideoDetail,
    default_uploader: &str,
    default_type: &str,
    group_by_uploader: bool,
    upload_requested: bool,
    site: &str,
) -> (JobItemInput, bool) {
    let item_site = if !detail.page_url.is_empty() {
        detect_site_from_url(Some(&detail.page_url)).to_owned()
    } else {
        normalize_site(site)
    };
    let uploader = if group_by_uploader && !detail.uploader_username.trim().is_empty() {
        detail.uploader_username.trim().to_owned()
    } else {
        default_uploader.to_owned()
    };
    let ttype = if group_by_uploader && !detail.uploader_type.trim().is_empty() {
        detail.uploader_type.trim().to_lowercase()
    } else {
        default_type.to_owned()
    };
    let has_url = detail
        .download_url
        .as_deref()
        .is_some_and(|u| !u.trim().is_empty());
    let (status, error_message) = if detail.filtered_out {
        (
            "skipped".to_owned(),
            detail
                .error
                .clone()
                .unwrap_or_else(|| "不满足筛选条件，跳过".to_owned()),
        )
    } else if !has_url || detail.error.is_some() {
        (
            "failed".to_owned(),
            detail
                .error
                .clone()
                .unwrap_or_else(|| "未能解析到视频直链".to_owned()),
        )
    } else {
        ("pending".to_owned(), String::new())
    };
    let pending = status == "pending";
    (
        JobItemInput {
            site: item_site,
            viewkey: detail.viewkey.clone(),
            title: if detail.title.is_empty() {
                detail.viewkey.clone()
            } else {
                detail.title.clone()
            },
            uploader,
            target_type: ttype,
            page_url: detail.page_url.clone(),
            download_url: detail.download_url.clone().unwrap_or_default(),
            referer_url: if detail.referer_url.is_empty() {
                detail.page_url.clone()
            } else {
                detail.referer_url.clone()
            },
            quality: detail.quality.clone(),
            status,
            upload_requested: Some(upload_requested),
            error_message,
            published_at: detail.published_at.clone(),
            duration_seconds: detail.duration_seconds,
            video_format: detail.video_format.clone(),
            ..JobItemInput::default()
        },
        pending,
    )
}

impl TaskManager {
    fn scan_progress(
        &self,
        job_id: i64,
        identity: &ScanIdentity,
        position: Option<(usize, usize)>,
        prior: i64,
    ) -> OnPageProgressCallback {
        let events = self.events().clone();
        let identity = identity.clone();
        let callback: OnPageProgressCallback = Arc::new(move |page, _, found| {
            let current = identity.lock().unwrap_or_else(|p| p.into_inner()).0.clone();
            let mut status = Map::from_iter([
                ("current_target".to_owned(), json!(current)),
                ("page".to_owned(), json!(page)),
                ("found_videos".to_owned(), json!(prior + found)),
            ]);
            if let Some((index, total)) = position {
                status.insert("mode".to_owned(), json!("pages"));
                status.insert("target_index".to_owned(), json!(index));
                status.insert("total_targets".to_owned(), json!(total));
            } else {
                status.insert("mode".to_owned(), json!("baseline"));
            }
            events.emit_scan_status(job_id, &status);
        });
        callback(1, 0, 0);
        callback
    }

    fn scan_canonical_target(
        &self,
        identity: &ScanIdentity,
        target_id: Option<i64>,
        errors: &Arc<Mutex<Vec<String>>>,
    ) -> OnCanonicalTargetCallback {
        let mgr = self.clone();
        let identity = identity.clone();
        let errors = errors.clone();
        Arc::new(move |kind, user| {
            let mgr = mgr.clone();
            let errors = errors.clone();
            let identity = identity.clone();
            Box::pin(async move {
                if let Some(id) = target_id {
                    let patch = Map::from_iter([
                        ("username".to_owned(), json!(user)),
                        ("target_type".to_owned(), json!(kind)),
                    ]);
                    match mgr.repo().update_target(id, &patch).await {
                        Ok(Some(_)) => {
                            mgr.events().broadcast("targets_changed", json!({}));
                            mgr.events().broadcast("overview_changed", json!({}));
                        }
                        result => {
                            let message = match result {
                                Err(err) => format!("更新规范目标失败: {err}"),
                                _ => "监控目标已不存在".to_owned(),
                            };
                            errors
                                .lock()
                                .unwrap_or_else(|p| p.into_inner())
                                .push(message);
                        }
                    }
                }
                *identity.lock().unwrap_or_else(|p| p.into_inner()) = (user, kind);
            })
        })
    }

    async fn export_candidates(
        &self,
        ctx: &Arc<TaskHttpContext>,
        settings: &RuntimeSettings,
        urls: Vec<String>,
        options: DetailFetchOptions,
        linkage: Option<OnDetailParsedCallback>,
        results: &mut ExportResults,
    ) {
        let xh_ctx = self.current_xh_ctx();
        let requests =
            urls.into_iter().enumerate().map(|(index, url)| {
                let site_ctx = self.ctx_for_site(ctx, &xh_ctx, detect_site_from_url(Some(&url)));
                let mut opts = options.clone();
                opts.item_num = index as i64 + 1;
                async move {
                    fetch_single_video_detail(&site_ctx, &url, &settings.selectors, &opts).await
                }
            });
        let mut details = futures_util::stream::iter(requests)
            .buffered(settings.max_concurrent_video_details.max(1) as usize);
        while let Some(detail) = details.next().await {
            if ctx.is_cancelled() {
                break;
            }
            results.record(&detail);
            if let Some(callback) = &linkage
                && (detail.error.is_none() || detail.filtered_out)
            {
                callback(detail).await;
            }
        }
    }

    async fn save_export(
        &self,
        job_id: i64,
        results: ExportResults,
        scan_errors: &[String],
    ) -> anyhow::Result<()> {
        let text = format_export_lines(&results.urls);
        let done = text.lines().count();
        let failed = results.failures.len();
        let mut errors = Vec::new();
        if let Some(msg) = scan_errors.first() {
            errors.push(format!("扫描未完成：{msg}"));
        }
        if let Some((_, reason)) = results.failures.values().min_by_key(|(order, _)| *order) {
            errors.push(format!("{failed} 条解析失败：{reason}"));
        }
        let fields = Map::from_iter([
            ("export_text".to_owned(), json!(text)),
            ("total_items".to_owned(), json!(done + failed)),
            ("done_items".to_owned(), json!(done)),
            ("failed_items".to_owned(), json!(failed)),
            ("error_message".to_owned(), json!(errors.join("；"))),
        ]);
        if let Some(updated) = self.repo().update_job(job_id, &fields).await? {
            self.events()
                .broadcast("job_updated", Value::Object(updated));
        }
        self.events().emit_log(
            "INFO",
            &format!("已导出 {done} 条链接，{failed} 条解析失败。"),
            Some(job_id),
        );
        Ok(())
    }

    fn ctx_for_site<'a>(
        &self,
        ph_ctx: &'a Arc<TaskHttpContext>,
        xh_ctx: &'a Option<Arc<TaskHttpContext>>,
        site: &str,
    ) -> Arc<TaskHttpContext> {
        if normalize_site(site) == "xhamster"
            && let Some(xh) = xh_ctx.as_ref()
        {
            return xh.clone();
        }
        ph_ctx.clone()
    }

    fn resolve_requested_qualities(
        params: &Map<String, Value>,
        settings: &RuntimeSettings,
    ) -> Option<BTreeSet<String>> {
        match params.get("quality") {
            None | Some(Value::Null) => quality_set(Some(&settings.preferred_quality)),
            Some(Value::String(s)) => quality_set(Some(s)),
            Some(_) => None,
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn create_items_from_details(
        &self,
        job_id: i64,
        details: &[&VideoDetail],
        default_uploader: &str,
        default_type: &str,
        group_by_uploader: bool,
        upload_requested: bool,
        site: &str,
        seen_item_keys: &mut HashSet<String>,
    ) -> anyhow::Result<Vec<i64>> {
        let mut specs: Vec<JobItemInput> = Vec::new();
        let mut pending_indices: Vec<usize> = Vec::new();
        for &detail in details {
            let key = item_key(&detail.viewkey, &detail.page_url);
            if !key.is_empty() && !seen_item_keys.insert(key) {
                continue;
            }
            let (spec, pending) = build_job_item_input(
                detail,
                default_uploader,
                default_type,
                group_by_uploader,
                upload_requested,
                site,
            );
            if pending {
                pending_indices.push(specs.len());
            }
            specs.push(spec);
        }
        if specs.is_empty() {
            return Ok(Vec::new());
        }
        let inserted = self.repo().add_job_items_batch(job_id, &specs).await?;
        self.events()
            .broadcast("job_items_changed", json!({"job_id": job_id}));
        let mut created_pending = Vec::new();
        for idx in pending_indices {
            if let Some(row) = inserted.get(idx) {
                let id = json_i64(row, "id");
                if id > 0 {
                    created_pending.push(id);
                }
            }
        }
        Ok(created_pending)
    }

    async fn prepare_resume_items(
        &self,
        items: &[Map<String, Value>],
        params: &Map<String, Value>,
        settings: &RuntimeSettings,
    ) -> anyhow::Result<ResumeItems> {
        let mut item_ids = Vec::new();
        let mut parse_specs = HashMap::new();
        let mut item_qualities: HashMap<i64, Option<BTreeSet<String>>> = HashMap::new();
        let from_urls = params
            .get("urls")
            .and_then(Value::as_array)
            .is_some_and(|a| !a.is_empty());
        let group_by_uploader = from_urls
            && params
                .get("group_by_uploader")
                .and_then(Value::as_bool)
                .unwrap_or(true);
        if items.is_empty() {
            return Ok((item_ids, parse_specs, item_qualities));
        }
        let qualities = ResumeQualities::load(self, params, settings).await?;
        let keys = items
            .iter()
            .filter(|row| !json_str(row, "local_path").is_empty())
            .map(|row| json_str(row, "viewkey").to_owned())
            .collect::<Vec<_>>();
        let ledgers: HashMap<_, _> = self
            .repo()
            .get_videos_by_viewkeys(keys)
            .await?
            .into_iter()
            .map(|row| (json_str(&row, "viewkey").to_owned(), row))
            .collect();
        let temp_root = self.env().temp_dir();
        let downloads_root = self.env().downloads_dir();
        let min_size = settings.min_file_size_bytes.max(0) as u64;

        for item in items {
            let status = json_str(item, "status");
            if status != "pending" {
                continue;
            }
            let iid = json_i64(item, "id");
            if iid <= 0 {
                continue;
            }
            let viewkey = json_str(item, "viewkey").to_owned();
            let site = item_site(item);
            let uploader = json_str(item, "uploader").to_owned();
            let target_type = json_str(item, "target_type").to_owned();
            let page_url = safe_video_page_url(
                Some(json_str(item, "page_url")).filter(|s| !s.is_empty()),
                &site,
                &viewkey,
            );
            let temp_path = json_str(item, "temp_path").to_owned();
            let local_path = json_str(item, "local_path").to_owned();

            let (verified_temp, _saved_bytes, cp_quality, _is_hls) = {
                let tp = temp_path.clone();
                let tr = temp_root.clone();
                let vk = viewkey.clone();
                tokio::task::spawn_blocking(move || retry_checkpoint(&tp, &tr, &vk))
                    .await
                    .unwrap_or_else(|_| (String::new(), 0, String::new(), false))
            };
            let has_local = if !local_path.is_empty() {
                let lp = local_path.clone();
                let dr = downloads_root.clone();
                let expected = expected_file_size(Some(item), ledgers.get(&viewkey));
                tokio::task::spawn_blocking(move || {
                    existing_local_file(&lp, &dr, min_size, expected).is_ok()
                })
                .await
                .unwrap_or(false)
            } else {
                false
            };

            let previous = if cp_quality.is_empty() {
                json_str(item, "quality")
            } else {
                &cp_quality
            };
            let requested = qualities.resolve(
                &site,
                &uploader,
                &target_type,
                previous,
                !verified_temp.is_empty() && !cp_quality.is_empty(),
            );
            item_qualities.insert(iid, requested);
            item_ids.push(iid);

            if !has_local && !page_url.is_empty() {
                let dl_url = json_str(item, "download_url").trim();
                if dl_url.is_empty() || !verified_temp.is_empty() {
                    parse_specs.insert(
                        iid,
                        PendingParseSpec {
                            item_id: iid,
                            page_url,
                            page_num: 0,
                            item_num: 0,
                            default_uploader: uploader.clone(),
                            default_type: target_type.clone(),
                            group_by_uploader,
                            uploader_hint: if !uploader.is_empty() && !from_urls {
                                Some((uploader, target_type))
                            } else {
                                None
                            },
                            site,
                        },
                    );
                }
            }
        }
        Ok((item_ids, parse_specs, item_qualities))
    }

    fn url_creator_linkage_handler(
        &self,
        job_id: i64,
        params: &Map<String, Value>,
        settings: &RuntimeSettings,
        ph_ctx: &Arc<TaskHttpContext>,
        xh_ctx: &Option<Arc<TaskHttpContext>>,
    ) -> Option<OnDetailParsedCallback> {
        let do_track = json_bool(params, "add_to_auto_track");
        let do_sub = json_bool(params, "subscribe_creator");
        if !do_track && !do_sub {
            return None;
        }
        let mgr = self.clone();
        let ph_ctx = ph_ctx.clone();
        let xh_ctx = xh_ctx.clone();
        let timeout = settings.request_timeout;
        let tracked_seen: Arc<Mutex<HashSet<(String, String)>>> =
            Arc::new(Mutex::new(HashSet::new()));
        let sub_seen: Arc<Mutex<HashSet<(String, String)>>> = Arc::new(Mutex::new(HashSet::new()));

        Some(Arc::new(move |detail: VideoDetail| {
            let mgr = mgr.clone();
            let ph_ctx = ph_ctx.clone();
            let xh_ctx = xh_ctx.clone();
            let tracked_seen = tracked_seen.clone();
            let sub_seen = sub_seen.clone();
            Box::pin(async move {
                let uname = detail.uploader_username.trim().to_owned();
                if uname.is_empty() || uname == "_currentUser_" {
                    return;
                }
                let site = detect_site_from_url(Some(&detail.page_url)).to_owned();
                let utype = if detail.uploader_type.trim().is_empty() {
                    if site == "xhamster" {
                        "creator".to_owned()
                    } else {
                        "model".to_owned()
                    }
                } else {
                    detail.uploader_type.trim().to_lowercase()
                };
                let key = (site.clone(), uname.to_lowercase());
                if do_track
                    && tracked_seen
                        .lock()
                        .unwrap_or_else(|p| p.into_inner())
                        .insert(key.clone())
                {
                    mgr.auto_track_creator(
                        job_id,
                        &site,
                        &uname,
                        &utype,
                        &detail.uploader_display_name,
                        &detail.uploader_avatar_url,
                    )
                    .await;
                }
                if do_sub
                    && sub_seen
                        .lock()
                        .unwrap_or_else(|p| p.into_inner())
                        .insert(key)
                {
                    let site_ctx = mgr.ctx_for_site(&ph_ctx, &xh_ctx, &site);
                    let referer = if detail.referer_url.is_empty() {
                        &detail.page_url
                    } else {
                        &detail.referer_url
                    };
                    let _ = mgr
                        .auto_subscribe_creator(
                            job_id,
                            &site_ctx,
                            &site,
                            &uname,
                            &utype,
                            detail.subscribe_action.as_ref(),
                            referer,
                            timeout,
                        )
                        .await;
                }
            }) as Pin<Box<dyn Future<Output = ()> + Send>>
        }))
    }

    // ------------------------------------------------------------------
    // 1. manual_target
    // ------------------------------------------------------------------
    pub(crate) async fn exec_manual_target(
        &self,
        job_id: i64,
        params: &Map<String, Value>,
        settings: &RuntimeSettings,
        ctx: &Arc<TaskHttpContext>,
    ) -> anyhow::Result<()> {
        let cancel = ctx.cancel_flag();
        let xh_ctx = self.current_xh_ctx();
        let site = normalize_site(json_str(params, "site"));
        let site_ctx = self.ctx_for_site(ctx, &xh_ctx, &site);
        let raw_type = {
            let t = json_str(params, "target_type").trim().to_lowercase();
            if t.is_empty() { "auto".to_owned() } else { t }
        };
        let is_self_col = raw_type == "liked" || (site == "xhamster" && raw_type == "favorites");
        let usernames = if is_self_col {
            vec!["_currentUser_".to_owned()]
        } else {
            parse_string_list(params.get("usernames"))
        };
        let pages_spec = json_str(params, "pages").trim().to_owned();
        let videos_spec = json_str(params, "videos").trim().to_owned();
        let include_keywords = split_csv_set(params.get("keywords").and_then(Value::as_str), true);
        let exclude_keywords =
            split_csv_set(params.get("exclude_keywords").and_then(Value::as_str), true);
        let preferred_qualities = Self::resolve_requested_qualities(params, settings);
        let redownload = json_bool(params, "redownload");
        let shorts_only =
            site == "xhamster" && raw_type != "favorites" && json_bool(params, "shorts_only");
        let auto_upload = effective_auto_upload(params, settings);
        let export_only = json_bool(params, "export_only");
        let add_to_auto_track = !is_self_col && json_bool(params, "add_to_auto_track");
        let subscribe_creator = !is_self_col && json_bool(params, "subscribe_creator");
        let rescan = params.get("resume_mode").and_then(Value::as_str) == Some("rescan");

        let historical_items = if rescan {
            self.repo().list_job_items(job_id, None).await?
        } else {
            Vec::new()
        };
        let mut seen_keys: HashSet<String> = historical_items
            .iter()
            .map(|it| item_key(json_str(it, "viewkey"), json_str(it, "page_url")))
            .filter(|k| !k.is_empty())
            .collect();

        let mut all_item_ids: Vec<i64> = Vec::new();
        let mut parse_specs: HashMap<i64, PendingParseSpec> = HashMap::new();
        let mut exports = ExportResults::default();
        let mut prior_found = 0;
        let total_targets = usernames.len();
        let mut uploader_display_names: HashMap<String, String> = HashMap::new();
        let mut scan_errors: Vec<String> = Vec::new();

        for (target_index, raw_user) in usernames.into_iter().enumerate() {
            if cancel.is_cancelled() {
                break;
            }
            let mut uname = raw_user.trim().to_owned();
            let mut utype = raw_type.clone();
            let xh_first_pages = if site == "xhamster" {
                Some(Arc::new(XhFirstPages::new()))
            } else {
                None
            };
            let mut resolved_display = String::new();
            let mut resolved_avatar = String::new();

            if utype == "auto" {
                if site == "xhamster" {
                    if let Some((t, u, dn, av)) = resolve_xhamster_target_with_profile(
                        &site_ctx,
                        &uname,
                        None,
                        settings.request_timeout.min(15.0),
                        xh_first_pages.as_deref(),
                    )
                    .await
                    {
                        utype = t;
                        if !u.trim().is_empty() {
                            uname = u;
                        }
                        resolved_display = dn;
                        resolved_avatar = av;
                    } else {
                        utype = "creator".to_owned();
                    }
                } else {
                    match resolve_target_type(
                        &site_ctx,
                        &uname,
                        None,
                        settings.request_timeout.min(15.0),
                    )
                    .await
                    {
                        Some(detected) if detected == "channel" => {
                            let msg = format!("目标 '{uname}' 是 Channel，暂不支持");
                            self.events().emit_log("WARNING", &msg, Some(job_id));
                            scan_errors.push(msg);
                            continue;
                        }
                        Some(detected) => utype = detected,
                        None => utype = "model".to_owned(),
                    }
                }
            }

            let default_uploader = if utype == "liked" {
                "My_Liked".to_owned()
            } else if site == "xhamster" && utype == "favorites" {
                "My_Favorites".to_owned()
            } else {
                uname.clone()
            };
            let identity = Arc::new(Mutex::new((default_uploader.clone(), utype.clone())));
            let progress = self.scan_progress(
                job_id,
                &identity,
                Some((target_index + 1, total_targets)),
                prior_found,
            );

            let list_url = build_target_list_url(
                if uname == "_currentUser_" {
                    None
                } else {
                    Some(&uname)
                },
                &utype,
                &site,
                shorts_only,
            );
            self.events().emit_log(
                "INFO",
                &format!("开始扫描目标 {default_uploader} ({utype}): {list_url}"),
                Some(job_id),
            );

            let profile_slot: Arc<Mutex<(String, String)>> = Arc::new(Mutex::new((
                resolved_avatar.clone(),
                resolved_display.clone(),
            )));
            let subscribe_slot: Arc<Mutex<Option<(SubscribeAction, String)>>> =
                Arc::new(Mutex::new(None));
            let target_errors: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));

            let on_profile: OnProfileCallback = {
                let profile_slot = profile_slot.clone();
                Arc::new(move |avatar, display_name| {
                    let profile_slot = profile_slot.clone();
                    Box::pin(async move {
                        let mut guard = profile_slot.lock().unwrap_or_else(|p| p.into_inner());
                        if !avatar.is_empty() {
                            guard.0 = avatar;
                        }
                        if !display_name.is_empty() {
                            guard.1 = display_name;
                        }
                    })
                })
            };

            let on_subscribe: Option<OnSubscribeActionCallback> = if subscribe_creator {
                let slot = subscribe_slot.clone();
                Some(Arc::new(move |action: SubscribeAction, referer: String| {
                    let slot = slot.clone();
                    Box::pin(async move {
                        let mut guard = slot.lock().unwrap_or_else(|p| p.into_inner());
                        if guard.is_none() {
                            *guard = Some((action, referer));
                        }
                    })
                }))
            } else {
                None
            };

            let on_error: OnErrorCallback = {
                let errs = target_errors.clone();
                Arc::new(move |msg: String| {
                    errs.lock().unwrap_or_else(|p| p.into_inner()).push(msg);
                })
            };

            let scan_opts = ScanListOptions {
                target_type: Some(utype.clone()),
                pages_spec: (!pages_spec.is_empty()).then_some(pages_spec.clone()),
                videos_spec: (!videos_spec.is_empty()).then_some(videos_spec.clone()),
                catch_up: false,
                delay_min: settings.page_delay_min,
                delay_max: settings.page_delay_max,
                page_concurrency: settings.max_concurrent_list_pages.max(1) as usize,
                timeout: settings.request_timeout,
                profile_username: (!is_self_col).then_some(uname.clone()),
                on_profile: Some(on_profile),
                on_subscribe_action: on_subscribe,
                on_canonical_target: (!is_self_col)
                    .then(|| self.scan_canonical_target(&identity, None, &target_errors)),
                on_page_progress: Some(progress),
                on_error: Some(on_error),
                include_bound_user: !shorts_only,
                include_shorts: true,
                xh_first_pages,
                ..ScanListOptions::default()
            };

            let listed =
                scan_list_pages(&site_ctx, &list_url, &settings.selectors, scan_opts).await;
            if cancel.is_cancelled() {
                break;
            }

            prior_found += listed.len() as i64;
            let (default_uploader, utype) =
                identity.lock().unwrap_or_else(|p| p.into_inner()).clone();
            let uname = if is_self_col {
                uname
            } else {
                default_uploader.clone()
            };
            let (final_avatar, final_display) = profile_slot
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .clone();
            if !is_self_col && (!final_avatar.is_empty() || !final_display.is_empty()) {
                self.repo()
                    .update_target_profile_by_username(
                        &uname,
                        &utype,
                        &final_avatar,
                        &final_display,
                        &site,
                    )
                    .await?;
                if !final_display.is_empty() {
                    self.repo()
                        .update_videos_uploader_display_name(&site, &uname, &final_display)
                        .await?;
                }
            }
            if !final_display.is_empty() {
                uploader_display_names.insert(default_uploader.clone(), final_display.clone());
            }

            if add_to_auto_track {
                self.auto_track_creator(
                    job_id,
                    &site,
                    &uname,
                    &utype,
                    &final_display,
                    &final_avatar,
                )
                .await;
            }
            if subscribe_creator {
                let captured = subscribe_slot
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .clone();
                let (action_opt, ref_url) = match captured {
                    Some((a, r)) => (Some(a), r),
                    None => (
                        None,
                        build_target_list_url(Some(&uname), &utype, &site, shorts_only),
                    ),
                };
                let _ = self
                    .auto_subscribe_creator(
                        job_id,
                        &site_ctx,
                        &site,
                        &uname,
                        &utype,
                        action_opt.as_ref(),
                        &ref_url,
                        settings.request_timeout,
                    )
                    .await;
            }

            let t_errs = target_errors
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .clone();
            scan_errors.extend(t_errs);

            if export_only {
                let options = DetailFetchOptions {
                    preferred_qualities: preferred_qualities.clone(),
                    include_keywords: include_keywords.clone(),
                    exclude_keywords: exclude_keywords.clone(),
                    uploader_hint: Some((default_uploader, utype)),
                    xh_preferred_codec: settings.xh_preferred_codec.clone(),
                    timeout: Some(settings.request_timeout),
                    ..DetailFetchOptions::default()
                };
                self.export_candidates(
                    ctx,
                    settings,
                    listed.into_iter().map(|video| video.url).collect(),
                    options,
                    None,
                    &mut exports,
                )
                .await;
                continue;
            }

            let mut item_inputs: Vec<JobItemInput> = Vec::new();
            let mut listed_kept: Vec<ListedVideo> = Vec::new();
            for lv in listed {
                let key = item_key(&lv.viewkey, &lv.url);
                if !key.is_empty() && !seen_keys.insert(key) {
                    continue;
                }
                item_inputs.push(JobItemInput {
                    site: detect_site_from_url(Some(&lv.url)).to_owned(),
                    viewkey: lv.viewkey.clone(),
                    title: if lv.title.is_empty() {
                        lv.viewkey.clone()
                    } else {
                        lv.title.clone()
                    },
                    uploader: default_uploader.clone(),
                    target_type: utype.clone(),
                    page_url: lv.url.clone(),
                    referer_url: lv.url.clone(),
                    status: "pending".to_owned(),
                    upload_requested: Some(auto_upload),
                    published_at: lv.published_at.clone(),
                    duration_seconds: lv.duration_seconds,
                    ..JobItemInput::default()
                });
                listed_kept.push(lv);
            }
            if !item_inputs.is_empty() {
                let inserted = self
                    .repo()
                    .add_job_items_batch(job_id, &item_inputs)
                    .await?;
                for (row, lv) in inserted.iter().zip(listed_kept.iter()) {
                    let iid = json_i64(row, "id");
                    if iid <= 0 {
                        continue;
                    }
                    all_item_ids.push(iid);
                    parse_specs.insert(
                        iid,
                        PendingParseSpec {
                            item_id: iid,
                            page_url: lv.url.clone(),
                            page_num: lv.page_num,
                            item_num: lv.item_num,
                            default_uploader: default_uploader.clone(),
                            default_type: utype.clone(),
                            group_by_uploader: false,
                            uploader_hint: Some((default_uploader.clone(), utype.clone())),
                            site: detect_site_from_url(Some(&lv.url)).to_owned(),
                        },
                    );
                }
                self.events()
                    .broadcast("job_items_changed", json!({"job_id": job_id}));
            }
        }

        if cancel.is_cancelled() {
            return Ok(());
        }

        self.events().clear_scan_status(job_id);
        if export_only {
            return self.save_export(job_id, exports, &scan_errors).await;
        }

        if !scan_errors.is_empty() {
            let mut fields = Map::new();
            fields.insert(
                "error_message".to_owned(),
                Value::String(format!("扫描未完成：{}", scan_errors[0])),
            );
            let _ = self.repo().update_job(job_id, &fields).await;
        }

        let (resumed_ids, resumed_specs, resumed_qualities) =
            if rescan && !historical_items.is_empty() {
                self.prepare_resume_items(&historical_items, params, settings)
                    .await?
            } else {
                (Vec::new(), HashMap::new(), HashMap::new())
            };
        let mut pipeline_ids = resumed_ids;
        pipeline_ids.extend(all_item_ids);
        parse_specs.extend(resumed_specs);

        if let Ok(Some(updated)) = self.repo().recalculate_job_counts(job_id, false, 0).await {
            self.events()
                .broadcast("job_updated", Value::Object(updated));
        }

        if pipeline_ids.is_empty() {
            self.events()
                .emit_log("INFO", "未找到可下载的视频。", Some(job_id));
            return Ok(());
        }

        let opts = PipelineOptions {
            auto_upload,
            redownload,
            preferred_qualities,
            item_preferred_qualities: if resumed_qualities.is_empty() {
                None
            } else {
                Some(resumed_qualities)
            },
            allow_reparse_retry: true,
            parse_specs: if parse_specs.is_empty() {
                None
            } else {
                Some(parse_specs)
            },
            include_keywords,
            exclude_keywords,
            on_detail_parsed: None,
            require_detail_for_skipped: false,
            uploader_display_names,
        };
        self.run_download_upload_pipeline(job_id, pipeline_ids, settings, ctx, opts)
            .await;
        Ok(())
    }

    // ------------------------------------------------------------------
    // 2. manual_urls
    // ------------------------------------------------------------------
    pub(crate) async fn exec_manual_urls(
        &self,
        job_id: i64,
        params: &Map<String, Value>,
        settings: &RuntimeSettings,
        ctx: &Arc<TaskHttpContext>,
    ) -> anyhow::Result<()> {
        let cancel = ctx.cancel_flag();
        let xh_ctx = self.current_xh_ctx();
        let raw_urls = parse_string_list(params.get("urls"));
        let (urls, _) = collect_video_urls(&raw_urls);
        let group_by_uploader = params
            .get("group_by_uploader")
            .and_then(Value::as_bool)
            .unwrap_or(true);
        let batch_name = {
            let b = json_str(params, "batch_name").trim();
            if b.is_empty() {
                "url_batch".to_owned()
            } else {
                b.to_owned()
            }
        };
        let preferred_qualities = Self::resolve_requested_qualities(params, settings);
        let include_keywords = split_csv_set(params.get("keywords").and_then(Value::as_str), true);
        let exclude_keywords =
            split_csv_set(params.get("exclude_keywords").and_then(Value::as_str), true);
        let redownload = json_bool(params, "redownload");
        let auto_upload = effective_auto_upload(params, settings);
        let export_only = json_bool(params, "export_only");
        let rescan = params.get("resume_mode").and_then(Value::as_str) == Some("rescan");

        if export_only {
            let linkage = self.url_creator_linkage_handler(job_id, params, settings, ctx, &xh_ctx);
            let options = DetailFetchOptions {
                preferred_qualities,
                include_keywords,
                exclude_keywords,
                xh_preferred_codec: settings.xh_preferred_codec.clone(),
                timeout: Some(settings.request_timeout),
                ..DetailFetchOptions::default()
            };
            let mut results = ExportResults::default();
            self.export_candidates(ctx, settings, urls, options, linkage, &mut results)
                .await;
            if cancel.is_cancelled() {
                return Ok(());
            }
            return self.save_export(job_id, results, &[]).await;
        }

        let historical_items = if rescan {
            self.repo().list_job_items(job_id, None).await?
        } else {
            Vec::new()
        };
        let mut seen_keys: HashSet<String> = historical_items
            .iter()
            .map(|it| item_key(json_str(it, "viewkey"), json_str(it, "page_url")))
            .filter(|k| !k.is_empty())
            .collect();

        let mut item_inputs = Vec::new();
        let mut kept_urls = Vec::new();
        for url in &urls {
            let vkey = extract_viewkey_from_url(Some(url)).unwrap_or_default();
            let key = item_key(&vkey, url);
            if !key.is_empty() && !seen_keys.insert(key) {
                continue;
            }
            let site = detect_site_from_url(Some(url)).to_owned();
            let default_type = if site == "xhamster" {
                "creator".to_owned()
            } else {
                "model".to_owned()
            };
            item_inputs.push(JobItemInput {
                site,
                viewkey: vkey.clone(),
                title: if vkey.is_empty() { url.clone() } else { vkey },
                uploader: batch_name.clone(),
                target_type: default_type,
                page_url: url.clone(),
                referer_url: url.clone(),
                status: "pending".to_owned(),
                upload_requested: Some(auto_upload),
                ..JobItemInput::default()
            });
            kept_urls.push(url.clone());
        }

        let mut new_ids = Vec::new();
        let mut parse_specs: HashMap<i64, PendingParseSpec> = HashMap::new();
        if !item_inputs.is_empty() {
            let inserted = self
                .repo()
                .add_job_items_batch(job_id, &item_inputs)
                .await?;
            for (idx, (row, url)) in inserted.iter().zip(kept_urls.iter()).enumerate() {
                let iid = json_i64(row, "id");
                if iid <= 0 {
                    continue;
                }
                let site = detect_site_from_url(Some(url)).to_owned();
                let default_type = if site == "xhamster" {
                    "creator".to_owned()
                } else {
                    "model".to_owned()
                };
                new_ids.push(iid);
                parse_specs.insert(
                    iid,
                    PendingParseSpec {
                        item_id: iid,
                        page_url: url.clone(),
                        page_num: 1,
                        item_num: (idx + 1) as i64,
                        default_uploader: batch_name.clone(),
                        default_type,
                        group_by_uploader,
                        uploader_hint: None,
                        site,
                    },
                );
            }
            self.events()
                .broadcast("job_items_changed", json!({"job_id": job_id}));
        }

        if cancel.is_cancelled() {
            return Ok(());
        }

        let (resumed_ids, resumed_specs, resumed_qualities) =
            if rescan && !historical_items.is_empty() {
                self.prepare_resume_items(&historical_items, params, settings)
                    .await?
            } else {
                (Vec::new(), HashMap::new(), HashMap::new())
            };
        let mut pipeline_ids = resumed_ids;
        pipeline_ids.extend(new_ids);
        parse_specs.extend(resumed_specs);

        if let Ok(Some(updated)) = self.repo().recalculate_job_counts(job_id, false, 0).await {
            self.events()
                .broadcast("job_updated", Value::Object(updated));
        }
        if pipeline_ids.is_empty() {
            self.events()
                .emit_log("INFO", "没有待处理的视频链接。", Some(job_id));
            return Ok(());
        }

        let linkage_cb = self.url_creator_linkage_handler(job_id, params, settings, ctx, &xh_ctx);
        let require_detail = linkage_cb.is_some();
        let opts = PipelineOptions {
            auto_upload,
            redownload,
            preferred_qualities,
            item_preferred_qualities: if resumed_qualities.is_empty() {
                None
            } else {
                Some(resumed_qualities)
            },
            allow_reparse_retry: true,
            parse_specs: if parse_specs.is_empty() {
                None
            } else {
                Some(parse_specs)
            },
            include_keywords,
            exclude_keywords,
            on_detail_parsed: linkage_cb,
            require_detail_for_skipped: require_detail,
            uploader_display_names: HashMap::new(),
        };
        self.run_download_upload_pipeline(job_id, pipeline_ids, settings, ctx, opts)
            .await;
        Ok(())
    }

    // ------------------------------------------------------------------
    // 3 & 4. auto_update & check_updates
    // ------------------------------------------------------------------
    async fn collect_pending_upload_items(
        &self,
        job_id: i64,
        settings: &RuntimeSettings,
        existing_keys: &mut HashSet<String>,
    ) -> anyhow::Result<(Vec<i64>, HashSet<String>)> {
        let limit = settings.max_pending_upload_files.max(10);
        let cursor = self.take_pending_upload_cursor();
        let cursor_ref = cursor.as_ref().map(|(a, b)| (a.as_str(), b.as_str()));
        let mut rows = self
            .repo()
            .list_pending_upload_videos(limit, cursor_ref)
            .await?;
        if rows.is_empty() && cursor.is_some() {
            self.set_pending_upload_cursor(None);
            rows = self.repo().list_pending_upload_videos(limit, None).await?;
        }
        if rows.is_empty() {
            return Ok((Vec::new(), HashSet::new()));
        }
        if let Some(last) = rows.last() {
            let qa = json_str(last, "queued_at").to_owned();
            let vk = json_str(last, "viewkey").to_owned();
            if !qa.is_empty() && !vk.is_empty() {
                self.set_pending_upload_cursor(Some((qa, vk)));
            }
        }
        let downloads_root = self.env().downloads_dir();
        let min_size = settings.min_file_size_bytes.max(0) as u64;
        let mut missing_vkeys = Vec::new();
        let mut specs = Vec::new();
        let mut created_keys = HashSet::new();
        for row in rows {
            let vk = json_str(&row, "viewkey").to_owned();
            let lp = json_str(&row, "local_path").to_owned();
            if vk.is_empty() || lp.is_empty() {
                continue;
            }
            let site = normalize_site(json_str(&row, "site"));
            let page_url = safe_video_page_url(
                Some(json_str(&row, "video_page_url")).filter(|s| !s.is_empty()),
                &site,
                &vk,
            );
            let key = item_key(&vk, &page_url);
            if !existing_keys.insert(key.clone()) {
                continue;
            }
            created_keys.insert(key);
            let lp_check = lp.clone();
            let root = downloads_root.clone();
            let expected = expected_file_size(None, Some(&row));
            let found = tokio::task::spawn_blocking(move || {
                existing_local_file(&lp_check, &root, min_size, expected)
            })
            .await?;
            let actual_size = match found {
                Ok((_, size)) => size,
                Err(LocalFileError::Missing) => {
                    missing_vkeys.push((vk, lp));
                    continue;
                }
                Err(reason) => {
                    self.events().emit_log(
                        "WARNING",
                        &format!("待补传文件校验未通过，已保留原记录: {vk} ({reason:?})"),
                        Some(job_id),
                    );
                    continue;
                }
            };
            specs.push(JobItemInput {
                site,
                viewkey: vk,
                title: json_str(&row, "title").to_owned(),
                uploader: json_str(&row, "uploader").to_owned(),
                target_type: json_str(&row, "target_type").to_owned(),
                page_url: page_url.clone(),
                referer_url: page_url,
                quality: json_str(&row, "quality").to_owned(),
                status: "pending".to_owned(),
                local_path: lp,
                bytes_downloaded: actual_size as i64,
                bytes_total: expected.unwrap_or(actual_size) as i64,
                upload_requested: Some(true),
                published_at: json_str(&row, "published_at").to_owned(),
                duration_seconds: json_i64(&row, "duration_seconds"),
                ..JobItemInput::default()
            });
        }
        if !missing_vkeys.is_empty() {
            let removed = self
                .repo()
                .clear_missing_upload_paths(&missing_vkeys)
                .await?;
            self.events().emit_log(
                "INFO",
                &format!("已清理 {} 条本地文件缺失的待上传补偿记录。", removed),
                Some(job_id),
            );
        }
        if specs.is_empty() {
            return Ok((Vec::new(), created_keys));
        }
        let inserted = self.repo().add_job_items_batch(job_id, &specs).await?;
        self.events()
            .broadcast("job_items_changed", json!({"job_id": job_id}));
        let ids: Vec<i64> = inserted
            .iter()
            .map(|r| json_i64(r, "id"))
            .filter(|id| *id > 0)
            .collect();
        if !ids.is_empty() {
            self.events().emit_log(
                "INFO",
                &format!(
                    "检测到 {} 个待补偿上传的历史本地文件，将随本次任务一并上传。",
                    ids.len()
                ),
                Some(job_id),
            );
        }
        Ok((ids, created_keys))
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn exec_update_check(
        &self,
        job_id: i64,
        params: &Map<String, Value>,
        settings: &RuntimeSettings,
        ctx: &Arc<TaskHttpContext>,
        auto_download: bool,
        preloaded_targets: Option<Vec<Map<String, Value>>>,
        site_auth: &SiteAuthState,
    ) -> anyhow::Result<()> {
        let cancel = ctx.cancel_flag();
        let xh_ctx = self.current_xh_ctx();
        let targets = interleave_targets_by_site(match preloaded_targets {
            Some(list) => list,
            None => self.update_check_targets(params).await?,
        });
        let auto_upload = auto_download && effective_auto_upload(params, settings);
        let rescan = params.get("resume_mode").and_then(Value::as_str) == Some("rescan");
        let full_scan = settings.update_scan_mode == "full";

        let historical_items = if rescan {
            self.repo().list_job_items(job_id, None).await?
        } else {
            Vec::new()
        };
        let mut existing_keys: HashSet<String> = historical_items
            .iter()
            .map(|it| item_key(json_str(it, "viewkey"), json_str(it, "page_url")))
            .filter(|k| !k.is_empty())
            .collect();
        // Only needed for rescan upgrades: key -> existing job items that may
        // be inferior (skipped/failed) to a freshly parsed candidate.
        let mut historical_by_key: HashMap<String, Vec<HistoricalJobItem>> = HashMap::new();
        if rescan {
            for item in &historical_items {
                let key = item_key(json_str(item, "viewkey"), json_str(item, "page_url"));
                if key.is_empty() {
                    continue;
                }
                let priority = historical_item_priority(item);
                if priority == PRIORITY_DOWNLOADABLE {
                    // Pending/downloaded/done items are never upgraded by a
                    // rescan candidate, so keep them out of the index.
                    continue;
                }
                historical_by_key
                    .entry(key)
                    .or_default()
                    .push(HistoricalJobItem {
                        id: json_i64(item, "id"),
                        priority,
                        site: item_site(item),
                    });
            }
        }
        // Pre-index unfinished historical items once instead of scanning the
        // whole history for every target during rescan.
        let mut unfinished_history: HashMap<(String, String, String), Vec<String>> = HashMap::new();
        if rescan {
            for item in &historical_items {
                let viewkey = json_str(item, "viewkey").trim();
                if viewkey.is_empty()
                    || !matches!(
                        json_str(item, "status"),
                        "failed" | "cancelled" | "pending" | "downloading" | "remuxing"
                    )
                {
                    continue;
                }
                let bucket = (
                    item_site(item),
                    json_str(item, "uploader").trim().to_lowercase(),
                    json_str(item, "target_type").to_owned(),
                );
                unfinished_history
                    .entry(bucket)
                    .or_default()
                    .push(viewkey.to_owned());
            }
        }

        let (pending_upload_ids, pending_upload_keys) = if auto_upload {
            self.collect_pending_upload_items(job_id, settings, &mut existing_keys)
                .await?
        } else {
            (Vec::new(), HashSet::new())
        };

        if targets.is_empty() && pending_upload_ids.is_empty() && historical_items.is_empty() {
            self.events()
                .emit_log("INFO", "没有已启用的监控目标。", Some(job_id));
            return Ok(());
        }

        let target_concurrency = settings.update_target_concurrency.clamp(1, 16) as usize;
        let total_targets = targets.len();
        #[derive(Default)]
        struct LiveScanProgress {
            completed: usize,
            found_keys: HashSet<(String, String)>,
        }
        let live_progress = Arc::new(Mutex::new(LiveScanProgress::default()));
        let new_by_target: Arc<Mutex<Vec<(String, i64)>>> = Arc::new(Mutex::new(Vec::new()));
        let scanned_new_targets: Arc<Mutex<HashSet<i64>>> = Arc::new(Mutex::new(HashSet::new()));
        let target_by_new_key: Arc<Mutex<HashMap<String, i64>>> =
            Arc::new(Mutex::new(HashMap::new()));
        let checked_gaps: Arc<Mutex<HashSet<i64>>> = Arc::new(Mutex::new(HashSet::new()));

        let ordered_outcomes: Arc<Mutex<Vec<Option<UpdateTargetOutcome>>>> =
            Arc::new(Mutex::new((0..total_targets).map(|_| None).collect()));

        let sem = Arc::new(Semaphore::new(target_concurrency));
        let mut handles = Vec::with_capacity(total_targets);
        // Move the loaded history into the shared Arc instead of cloning the
        // whole Vec (rescan used to hold two full copies at peak).
        let hist_arc = Arc::new(historical_items);

        for (target_idx, target) in targets.iter().cloned().enumerate() {
            if cancel.is_cancelled() {
                break;
            }
            let permit = tokio::select! {
                _ = cancel.cancelled() => break,
                permit = sem.clone().acquire_owned() => permit,
            };
            let Ok(permit) = permit else {
                break;
            };
            if cancel.is_cancelled() {
                drop(permit);
                break;
            }
            let mgr = self.clone();
            let settings = settings.clone();
            let ph_ctx = ctx.clone();
            let xh_ctx = xh_ctx.clone();
            let cancel_c = cancel.clone();
            let live_progress = live_progress.clone();
            let ordered_outcomes = ordered_outcomes.clone();
            let hist_arc = hist_arc.clone();
            let site_auth_c = site_auth.clone();

            handles.push(tokio::spawn(async move {
                let _permit = permit;
                if cancel_c.is_cancelled() {
                    return;
                }
                let tid = json_i64(&target, "id");
                let tsite = normalize_site(json_str(&target, "site"));
                let site_ctx = mgr.ctx_for_site(&ph_ctx, &xh_ctx, &tsite);
                let orig_uname = json_str(&target, "username").to_owned();
                let orig_utype = {
                    let t = json_str(&target, "target_type").trim().to_lowercase();
                    if t.is_empty() {
                        if tsite == "xhamster" {
                            "creator".to_owned()
                        } else {
                            "model".to_owned()
                        }
                    } else {
                        t
                    }
                };
                let is_self_col =
                    orig_utype == "liked" || (tsite == "xhamster" && orig_utype == "favorites");
                let orig_default_uploader = if orig_utype == "liked" {
                    "My_Liked".to_owned()
                } else if tsite == "xhamster" && orig_utype == "favorites" {
                    "My_Favorites".to_owned()
                } else {
                    orig_uname.clone()
                };
                let target_state = Arc::new(Mutex::new((
                    orig_uname.clone(),
                    orig_utype.clone(),
                    orig_default_uploader.clone(),
                )));
                let display_label = {
                    let dn = json_str(&target, "display_name").trim();
                    if !dn.is_empty() {
                        dn.to_owned()
                    } else if orig_utype == "liked" {
                        "Liked Videos".to_owned()
                    } else if tsite == "xhamster" && orig_utype == "favorites" {
                        "xHamster Favorites".to_owned()
                    } else {
                        orig_uname.clone()
                    }
                };
                let target_pref_q = json_str(&target, "preferred_quality").trim();
                let qual_set = if !target_pref_q.is_empty() {
                    quality_set(Some(target_pref_q))
                } else {
                    quality_set(Some(&settings.preferred_quality))
                };

                // Auth preparation is now isolated per site / private target
                // type: only targets that actually depend on the failed
                // credentials are skipped, everything else keeps scanning.
                let auth_error = if tsite == "pornhub" {
                    site_auth_c.ph_error.as_ref().map(|reason| {
                        format!("[PornHub 认证] 凭据准备失败，已跳过该目标：{reason}")
                    })
                } else if tsite == "xhamster" && orig_utype == "favorites" {
                    site_auth_c.xh_error.as_ref().map(|reason| {
                        format!("[xHamster 认证] 收藏夹需要有效登录凭据，已跳过该目标：{reason}")
                    })
                } else {
                    None
                };
                if auth_error.is_some() {
                    let display_for_progress = display_label.clone();
                    ordered_outcomes
                        .lock()
                        .unwrap_or_else(|p| p.into_inner())[target_idx] =
                        Some(UpdateTargetOutcome {
                            target_id: tid,
                            site: tsite,
                            orig_default_uploader: orig_default_uploader.clone(),
                            default_uploader: orig_default_uploader,
                            orig_utype: orig_utype.clone(),
                            utype: orig_utype,
                            uname: orig_uname,
                            display: display_label,
                            qual_set,
                            candidates: Vec::new(),
                            errors: Vec::new(),
                            auth_error,
                            has_gap: false,
                        });
                    {
                        let mut progress = live_progress.lock().unwrap_or_else(|p| p.into_inner());
                        progress.completed += 1;
                        let mut scan_map = Map::new();
                        scan_map.insert("mode".to_owned(), Value::String("targets".to_owned()));
                        scan_map.insert(
                            "scanned".to_owned(),
                            Value::from(progress.completed as i64),
                        );
                        scan_map.insert("total".to_owned(), Value::from(total_targets as i64));
                        scan_map.insert(
                            "current_target".to_owned(),
                            Value::String(display_for_progress),
                        );
                        scan_map.insert(
                            "found_new".to_owned(),
                            Value::from(progress.found_keys.len() as i64),
                        );
                        mgr.events().emit_scan_status(job_id, &scan_map);
                    }
                    return;
                }

                {
                    let progress = live_progress.lock().unwrap_or_else(|p| p.into_inner());
                    let mut scan_map = Map::new();
                    scan_map.insert("mode".to_owned(), Value::String("targets".to_owned()));
                    scan_map.insert(
                        "scanned".to_owned(),
                        Value::from(progress.completed as i64),
                    );
                    scan_map.insert("total".to_owned(), Value::from(total_targets as i64));
                    scan_map.insert(
                        "current_target".to_owned(),
                        Value::String(display_label.clone()),
                    );
                    scan_map.insert(
                        "found_new".to_owned(),
                        Value::from(progress.found_keys.len() as i64),
                    );
                    mgr.events().emit_scan_status(job_id, &scan_map);
                }

                let on_profile: OnProfileCallback = {
                    let repo = mgr.repo().clone();
                    Arc::new(move |avatar: String, dn: String| {
                        let repo = repo.clone();
                        Box::pin(async move {
                            let _ = repo.update_target_profile(tid, &avatar, &dn).await;
                        })
                    })
                };

                let page_errors: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
                let on_canonical: Option<OnCanonicalTargetCallback> = if !is_self_col {
                    let mgr_c = mgr.clone();
                    let ts_c = target_state.clone();
                    let errs_c = page_errors.clone();
                    Some(Arc::new(move |canon_type: String, canon_user: String| {
                        let mgr_c = mgr_c.clone();
                        let ts_c = ts_c.clone();
                        let errs_c = errs_c.clone();
                        Box::pin(async move {
                            let (prev_u, prev_t) = {
                                let g = ts_c.lock().unwrap_or_else(|p| p.into_inner());
                                (g.0.clone(), g.1.clone())
                            };
                            if prev_u == "_currentUser_" {
                                return;
                            }
                            let mut patch = Map::new();
                            patch.insert("username".to_owned(), Value::String(canon_user.clone()));
                            patch.insert(
                                "target_type".to_owned(),
                                Value::String(canon_type.clone()),
                            );
                            match mgr_c.repo().update_target(tid, &patch).await {
                                Ok(Some(_)) => {
                                    {
                                        let mut g = ts_c.lock().unwrap_or_else(|p| p.into_inner());
                                        g.0 = canon_user.clone();
                                        g.1 = canon_type.clone();
                                        g.2 = canon_user.clone();
                                    }
                                    mgr_c.events().broadcast("overview_changed", json!({}));
                                    mgr_c.events().emit_log(
                                        "INFO",
                                        &format!(
                                            "目标 '{prev_u}' ({prev_t}) 已重定向至新标识 '{canon_user}' ({canon_type})，已自动更新监控目标及历史归属。"
                                        ),
                                        Some(job_id),
                                    );
                                }
                                Err(err) if is_sqlite_integrity_error(&err) => {
                                    // Another target already owns the canonical
                                    // identity: keep the old attribution and do
                                    // not migrate history.
                                    mgr_c.events().emit_log(
                                        "WARNING",
                                        &format!(
                                            "目标 '{prev_u}' 已重定向至 '{canon_user}' ({canon_type})，但监控列表中已存在同名目标，未自动覆盖（请清理重复目标）。"
                                        ),
                                        Some(job_id),
                                    );
                                }
                                other => {
                                    // Any other write failure leaves the target
                                    // identity undetermined. Keep scanning with
                                    // the old identity and surface the error so
                                    // it reaches last_error and the job result
                                    // instead of being reported as a conflict.
                                    let message = match other {
                                        Err(err) => format!(
                                            "目标 '{prev_u}' ({prev_t}) 重定向至 '{canon_user}' ({canon_type}) 时数据库写入失败，已保留旧归属: {err}"
                                        ),
                                        _ => format!(
                                            "目标 '{prev_u}' ({prev_t}) 重定向至 '{canon_user}' ({canon_type}) 时目标已不存在，已保留旧归属"
                                        ),
                                    };
                                    errs_c
                                        .lock()
                                        .unwrap_or_else(|p| p.into_inner())
                                        .push(message.clone());
                                    mgr_c.events().emit_log("ERROR", &message, Some(job_id));
                                }
                            }
                        })
                    }))
                } else {
                    None
                };

                let on_error: OnErrorCallback = {
                    let errs = page_errors.clone();
                    Arc::new(move |msg: String| {
                        errs.lock().unwrap_or_else(|p| p.into_inner()).push(msg);
                    })
                };

                let previous_error = json_str(&target, "last_error");
                let first_error = previous_error
                    .strip_prefix("[PornHub 扫描] ")
                    .unwrap_or(previous_error);
                let first_error = first_error
                    .strip_prefix("[xHamster 扫描] ")
                    .unwrap_or(first_error);
                let only_page1_failed = first_error.starts_with("列表第 1 页:")
                    && !previous_error.contains('；')
                    && json_i64(&target, "last_new_count") == 0;
                let has_gap = json_bool(&target, "download_gap");
                let needs_rescan = (auto_download && has_gap)
                    || (!previous_error.is_empty()
                        && !previous_error.contains("基线")
                        && !only_page1_failed);
                let catch_up = !full_scan
                    && !needs_rescan
                    && !(auto_download && rescan && !hist_arc.is_empty());

                let list_url = build_target_list_url(
                    if orig_uname == "_currentUser_" {
                        None
                    } else {
                        Some(&orig_uname)
                    },
                    &orig_utype,
                    &tsite,
                    false,
                );

                let lookup_repo = mgr.repo().clone();
                let lookup_errors = page_errors.clone();
                let lookup_skipped = Arc::new(move |vkeys: Vec<String>| {
                    let repo = lookup_repo.clone();
                    let errors = lookup_errors.clone();
                    Box::pin(async move {
                        match repo.get_known_viewkeys(Some(&vkeys), false).await {
                            Ok(known) => known.into_iter().collect::<BTreeSet<_>>(),
                            Err(err) => {
                                errors
                                    .lock()
                                    .unwrap_or_else(|p| p.into_inner())
                                    .push(format!("查询历史视频失败: {err}"));
                                // Do not treat unknown ledger state as a new video.
                                vkeys.into_iter().collect::<BTreeSet<_>>()
                            }
                        }
                    }) as Pin<Box<dyn Future<Output = BTreeSet<String>> + Send>>
                });

                let known_pages_hint = Some(json_i64(&target, "known_pages")).filter(|&p| p > 0);
                let on_pages_discovered: OnPagesDiscoveredCallback = {
                    let repo = mgr.repo().clone();
                    Arc::new(move |pages: i64| {
                        let repo = repo.clone();
                        Box::pin(async move {
                            let _ = repo.update_target_known_pages(tid, pages).await;
                        })
                    })
                };
                // Incremental (`catch_up`) scans stop as soon as they reach a
                // known video, so their coverage says nothing about the total
                // number of list pages.
                let refresh_known_pages = !catch_up;

                let scan_opts = ScanListOptions {
                    target_type: Some(orig_utype.clone()),
                    catch_up,
                    lookup_skipped: Some(lookup_skipped),
                    delay_min: settings.page_delay_min,
                    delay_max: settings.page_delay_max,
                    page_concurrency: settings.max_concurrent_list_pages.max(1) as usize,
                    timeout: settings.request_timeout,
                    profile_username: (!is_self_col).then_some(orig_uname.clone()),
                    on_profile: Some(on_profile),
                    on_canonical_target: on_canonical,
                    on_pages_discovered: refresh_known_pages.then_some(on_pages_discovered),
                    known_pages_hint,
                    on_error: Some(on_error),
                    include_bound_user: true,
                    include_shorts: true,
                    ..ScanListOptions::default()
                };

                let listed =
                    scan_list_pages(&site_ctx, &list_url, &settings.selectors, scan_opts).await;
                if cancel_c.is_cancelled() {
                    return;
                }

                let (uname, utype, default_uploader) = target_state
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .clone();
                let detail_items: Vec<(String, i64, i64)> = listed
                    .iter()
                    .map(|lv| (lv.url.clone(), lv.page_num, lv.item_num))
                    .collect();
                let fetch_opts = DetailFetchOptions {
                    preferred_qualities: qual_set.clone(),
                    uploader_hint: Some((default_uploader.clone(), utype.clone())),
                    xh_preferred_codec: settings.xh_preferred_codec.clone(),
                    download_context: true,
                    timeout: Some(settings.request_timeout),
                    ..DetailFetchOptions::default()
                };
                let details = if detail_items.is_empty() {
                    Vec::new()
                } else {
                    fetch_video_details_batch(
                        &site_ctx,
                        &detail_items,
                        &settings.selectors,
                        &fetch_opts,
                        settings.max_concurrent_video_details.max(1) as usize,
                    )
                    .await
                };
                if cancel_c.is_cancelled() {
                    return;
                }

                if !listed.is_empty() {
                    mgr.events().emit_log(
                        "INFO",
                        &format!(
                            "目标 '{}' 列表发现 {} 个候选，详情解析结束。",
                            display_label,
                            listed.len()
                        ),
                        Some(job_id),
                    );
                }

                let detail_vkeys: Vec<String> = details
                    .iter()
                    .filter(|d| !d.viewkey.is_empty())
                    .map(|d| d.viewkey.clone())
                    .collect();
                let canonical_known = match mgr
                    .repo()
                    .get_known_viewkeys(Some(&detail_vkeys), false)
                    .await
                {
                    Ok(known) => known,
                    Err(err) => {
                        page_errors
                            .lock()
                            .unwrap_or_else(|p| p.into_inner())
                            .push(format!("读取视频账本失败: {err}"));
                        detail_vkeys.into_iter().collect()
                    }
                };

                // Keep every target's candidates here: cross-target ownership is
                // decided once after all targets finish, so the result does not
                // depend on scan completion order or target concurrency.
                let mut candidates: Vec<VideoDetail> = details
                    .into_iter()
                    .filter(|d| d.viewkey.is_empty() || !canonical_known.contains(&d.viewkey))
                    .collect();
                let missing_cnt = candidates
                    .iter()
                    .filter(|d| d.error.as_deref() == Some("404 无效/已删除视频"))
                    .count();
                if missing_cnt > 0 {
                    mgr.events().emit_log(
                        "WARNING",
                        &format!(
                            "目标 '{}' 跳过 {} 个详情页 404 的视频。",
                            display_label, missing_cnt
                        ),
                        Some(job_id),
                    );
                    candidates.retain(|d| d.error.as_deref() != Some("404 无效/已删除视频"));
                }

                let detail_fail_count = candidates
                    .iter()
                    .filter(|d| {
                        !d.filtered_out
                            && (d.error.is_some()
                                || d.download_url.as_deref().is_none_or(str::is_empty))
                    })
                    .count();
                let mut errors = page_errors.lock().unwrap_or_else(|p| p.into_inner()).clone();
                if detail_fail_count > 0 {
                    errors.push(format!("{detail_fail_count} 个视频解析失败"));
                }
                let display_for_progress = display_label.clone();
                let new_keys_this_target: Vec<(String, String)> = candidates
                    .iter()
                    .filter(|detail| is_downloadable_detail(detail))
                    .filter_map(|detail| {
                        let key = item_key(&detail.viewkey, &detail.page_url);
                        (!key.is_empty()).then(|| (tsite.clone(), key))
                    })
                    .collect();
                ordered_outcomes.lock().unwrap_or_else(|p| p.into_inner())[target_idx] =
                    Some(UpdateTargetOutcome {
                        target_id: tid,
                        site: tsite,
                        orig_default_uploader,
                        default_uploader,
                        orig_utype,
                        utype,
                        uname,
                        display: display_label,
                        qual_set,
                        candidates,
                        errors,
                        auth_error: None,
                        has_gap,
                    });
                {
                    let mut progress = live_progress.lock().unwrap_or_else(|p| p.into_inner());
                    progress.completed += 1;
                    progress.found_keys.extend(new_keys_this_target);
                    let mut scan_map = Map::new();
                    scan_map.insert("mode".to_owned(), Value::String("targets".to_owned()));
                    scan_map.insert(
                        "scanned".to_owned(),
                        Value::from(progress.completed as i64),
                    );
                    scan_map.insert("total".to_owned(), Value::from(total_targets as i64));
                    scan_map.insert(
                        "current_target".to_owned(),
                        Value::String(display_for_progress),
                    );
                    scan_map.insert(
                        "found_new".to_owned(),
                        Value::from(progress.found_keys.len() as i64),
                    );
                    mgr.events().emit_scan_status(job_id, &scan_map);
                }
            }));
        }

        let mut target_error_count = 0usize;
        for h in handles {
            if h.await.is_err() {
                target_error_count += 1;
            }
        }

        let mut outcomes: Vec<UpdateTargetOutcome> =
            std::mem::take(&mut *ordered_outcomes.lock().unwrap_or_else(|p| p.into_inner()))
                .into_iter()
                .flatten()
                .collect();
        // Target id is the stable tie-breaker; outcome order itself follows the
        // request/DB order and must not influence ownership.
        outcomes.sort_by_key(|outcome| outcome.target_id);

        // Merge candidates by (site, viewkey): downloadable > retryable parse
        // failure > filtered skip. Ties fall back to the target id and page
        // position, so the owner never depends on target order or concurrency.
        let mut merged: HashMap<(String, String), CandidateOwner> = HashMap::new();
        for (outcome_index, outcome) in outcomes.iter().enumerate() {
            if outcome.auth_error.is_some() {
                continue;
            }
            for (candidate_index, detail) in outcome.candidates.iter().enumerate() {
                let key = item_key(&detail.viewkey, &detail.page_url);
                let key = if key.is_empty() {
                    format!("\u{0}{}\u{0}{}", outcome.target_id, candidate_index)
                } else {
                    key
                };
                let rank = (
                    detail_priority(detail),
                    outcome.target_id,
                    detail.page_num,
                    detail.item_num,
                    candidate_index,
                );
                let owner = CandidateOwner {
                    outcome: outcome_index,
                    candidate: candidate_index,
                    rank,
                };
                match merged.entry((outcome.site.clone(), key)) {
                    Entry::Vacant(slot) => {
                        slot.insert(owner);
                    }
                    Entry::Occupied(mut slot) => {
                        if rank < slot.get().rank {
                            slot.insert(owner);
                        }
                    }
                }
            }
        }
        let mut owned: Vec<Vec<usize>> = vec![Vec::new(); outcomes.len()];
        for owner in merged.values() {
            owned[owner.outcome].push(owner.candidate);
        }
        for (outcome_index, indices) in owned.iter_mut().enumerate() {
            let candidates = &outcomes[outcome_index].candidates;
            indices.sort_unstable_by_key(|&index| {
                let detail = &candidates[index];
                (detail.page_num, detail.item_num, index)
            });
        }
        let owned_valid: Vec<Vec<usize>> = owned
            .iter()
            .enumerate()
            .map(|(outcome_index, indices)| {
                indices
                    .iter()
                    .copied()
                    .filter(|&index| {
                        is_downloadable_detail(&outcomes[outcome_index].candidates[index])
                    })
                    .collect()
            })
            .collect();

        // Populate the target -> new-viewkey gap mapping and per-target gap
        // bookkeeping before any item is written. Valid new candidates take
        // precedence over unfinished historical items for the same viewkey.
        {
            let mut by_key = target_by_new_key.lock().unwrap_or_else(|p| p.into_inner());
            let mut scanned = scanned_new_targets
                .lock()
                .unwrap_or_else(|p| p.into_inner());
            let mut gaps = checked_gaps.lock().unwrap_or_else(|p| p.into_inner());
            for (outcome_index, outcome) in outcomes.iter().enumerate() {
                if !auto_download || outcome.auth_error.is_some() {
                    continue;
                }
                if !owned_valid[outcome_index].is_empty() {
                    scanned.insert(outcome.target_id);
                    for &candidate_index in &owned_valid[outcome_index] {
                        let viewkey = &outcome.candidates[candidate_index].viewkey;
                        if !viewkey.is_empty() {
                            by_key.insert(viewkey.clone(), outcome.target_id);
                        }
                    }
                }
                if outcome.has_gap && outcome.errors.is_empty() {
                    gaps.insert(outcome.target_id);
                }
            }
            if auto_download && rescan && !hist_arc.is_empty() {
                for outcome in &outcomes {
                    if outcome.auth_error.is_some() {
                        continue;
                    }
                    let mut uploaders = vec![outcome.orig_default_uploader.to_lowercase()];
                    let current_uploader = outcome.default_uploader.to_lowercase();
                    if !uploaders.contains(&current_uploader) {
                        uploaders.push(current_uploader);
                    }
                    let mut types = vec![outcome.orig_utype.clone()];
                    if !types.contains(&outcome.utype) {
                        types.push(outcome.utype.clone());
                    }
                    for uploader in &uploaders {
                        for target_type in &types {
                            let bucket =
                                (outcome.site.clone(), uploader.clone(), target_type.clone());
                            if let Some(viewkeys) = unfinished_history.get(&bucket) {
                                for viewkey in viewkeys {
                                    by_key.entry(viewkey.clone()).or_insert(outcome.target_id);
                                }
                            }
                        }
                    }
                }
            }
        }

        let mut new_item_ids: Vec<i64> = Vec::new();
        let mut item_qual_map: HashMap<i64, Option<BTreeSet<String>>> = HashMap::new();
        let mut check_notes: Vec<String> = Vec::new();
        let mut error_summaries: Vec<String> = Vec::new();
        let mut created_keys: HashSet<String> = HashSet::new();
        let mut promoted_items = false;

        for (outcome_index, outcome) in outcomes.iter().enumerate() {
            if cancel.is_cancelled() {
                break;
            }
            let had_errors = !outcome.errors.is_empty() || outcome.auth_error.is_some();
            let mark_error = match &outcome.auth_error {
                Some(message) => message.clone(),
                None => outcome
                    .errors
                    .iter()
                    .take(3)
                    .cloned()
                    .collect::<Vec<_>>()
                    .join("；"),
            };
            if had_errors {
                target_error_count += 1;
                error_summaries.push(format!(
                    "{}: {}",
                    outcome.display,
                    if mark_error.is_empty() {
                        "目标检查失败"
                    } else {
                        &mark_error
                    }
                ));
            }
            let new_vkeys: Vec<String> = owned_valid[outcome_index]
                .iter()
                .map(|&index| outcome.candidates[index].viewkey.clone())
                .collect();
            if let Err(err) = self
                .repo()
                .mark_target_checked(
                    outcome.target_id,
                    new_vkeys.len() as i64,
                    &mark_error,
                    Some(&new_vkeys),
                )
                .await
            {
                if !had_errors {
                    target_error_count += 1;
                    error_summaries.push(format!("{}: 保存目标检查状态失败", outcome.display));
                }
                self.events().emit_log(
                    "ERROR",
                    &format!("保存目标检查状态失败: {err}"),
                    Some(job_id),
                );
            }

            let new_count = new_vkeys.len() as i64;
            if new_count > 0 {
                let folder =
                    target_folder_name(Some(&outcome.uname), &outcome.utype, &outcome.site, None);
                let mut nbt = new_by_target.lock().unwrap_or_else(|p| p.into_inner());
                if let Some((_, count)) = nbt.iter_mut().find(|(key, _)| *key == folder) {
                    *count += new_count;
                } else {
                    nbt.push((folder, new_count));
                }
            }

            if auto_download {
                let mut to_create: Vec<&VideoDetail> = Vec::new();
                let mut to_promote: Vec<(&VideoDetail, i64)> = Vec::new();
                for &candidate_index in &owned[outcome_index] {
                    let detail = &outcome.candidates[candidate_index];
                    let key = item_key(&detail.viewkey, &detail.page_url);
                    if !key.is_empty() && created_keys.contains(&key) {
                        continue;
                    }
                    if !key.is_empty() && pending_upload_keys.contains(&key) {
                        created_keys.insert(key);
                        continue;
                    }
                    if !key.is_empty() && existing_keys.contains(&key) {
                        let mut same_site_items: Vec<&HistoricalJobItem> = Vec::new();
                        if let Some(items) = historical_by_key.get(&key) {
                            same_site_items = items
                                .iter()
                                .filter(|item| item.site == outcome.site)
                                .collect();
                        }
                        let best_priority = same_site_items.iter().map(|item| item.priority).min();
                        if let Some(best_priority) = best_priority
                            && detail_priority(detail) < best_priority
                            && let Some(item) = same_site_items
                                .iter()
                                .max_by_key(|item| (item.priority, -item.id))
                        {
                            to_promote.push((detail, item.id));
                            created_keys.insert(key);
                        }
                        continue;
                    }
                    to_create.push(detail);
                    if !key.is_empty() {
                        created_keys.insert(key);
                    }
                }
                if !to_create.is_empty() {
                    let created = self
                        .create_items_from_details(
                            job_id,
                            &to_create,
                            &outcome.default_uploader,
                            &outcome.utype,
                            false,
                            auto_upload,
                            &outcome.site,
                            &mut existing_keys,
                        )
                        .await?;
                    for cid in &created {
                        item_qual_map.insert(*cid, outcome.qual_set.clone());
                    }
                    new_item_ids.extend(created);
                }
                for (detail, item_id) in to_promote {
                    let (spec, _) = build_job_item_input(
                        detail,
                        &outcome.default_uploader,
                        &outcome.utype,
                        false,
                        auto_upload,
                        &outcome.site,
                    );
                    let mut fields = Map::new();
                    fields.insert("site".to_owned(), Value::String(spec.site));
                    fields.insert("viewkey".to_owned(), Value::String(spec.viewkey.clone()));
                    fields.insert("title".to_owned(), Value::String(spec.title));
                    fields.insert("uploader".to_owned(), Value::String(spec.uploader));
                    fields.insert("target_type".to_owned(), Value::String(spec.target_type));
                    fields.insert("download_url".to_owned(), Value::String(spec.download_url));
                    fields.insert("referer_url".to_owned(), Value::String(spec.referer_url));
                    fields.insert("quality".to_owned(), Value::String(spec.quality));
                    fields.insert("status".to_owned(), Value::String(spec.status.clone()));
                    fields.insert(
                        "error_message".to_owned(),
                        Value::String(spec.error_message.clone()),
                    );
                    fields.insert("upload_requested".to_owned(), json!(auto_upload));
                    fields.insert("published_at".to_owned(), Value::String(spec.published_at));
                    fields.insert("duration_seconds".to_owned(), json!(spec.duration_seconds));
                    fields.insert("video_format".to_owned(), Value::String(spec.video_format));
                    fields.insert("temp_path".to_owned(), Value::String(String::new()));
                    fields.insert("local_path".to_owned(), Value::String(String::new()));
                    fields.insert("bytes_downloaded".to_owned(), json!(0));
                    fields.insert("bytes_total".to_owned(), json!(0));
                    fields.insert("retry_count".to_owned(), json!(0));
                    match self.repo().update_job_item(item_id, &fields).await? {
                        Some(_) => {
                            promoted_items = true;
                            if spec.status == "pending" {
                                item_qual_map.insert(item_id, outcome.qual_set.clone());
                                new_item_ids.push(item_id);
                            }
                        }
                        None => {
                            self.events().emit_log(
                                "WARNING",
                                &format!("历史条目已不存在，无法升级: {}", spec.viewkey),
                                Some(job_id),
                            );
                        }
                    }
                }
            } else {
                let valid = &owned_valid[outcome_index];
                let mut lines: Vec<String> = Vec::new();
                if !valid.is_empty() {
                    lines.push(format!(
                        "**{}** 发现 {} 个新视频：",
                        outcome.display,
                        valid.len()
                    ));
                    for (i, &candidate_index) in valid.iter().enumerate() {
                        let d = &outcome.candidates[candidate_index];
                        let qual_tag = if d.quality.is_empty() {
                            String::new()
                        } else {
                            format!(" ({})", d.quality)
                        };
                        lines.push(format!(
                            "{}. {}{} - {}",
                            i + 1,
                            d.title,
                            qual_tag,
                            d.page_url
                        ));
                        self.events().emit_log(
                            "INFO",
                            &format!(
                                "[发现更新] {} #{}: {}{} - {}",
                                outcome.display,
                                i + 1,
                                d.title,
                                qual_tag,
                                d.page_url
                            ),
                            Some(job_id),
                        );
                    }
                }
                // Keep discovered videos whose media is playable on-site but
                // not downloadable visible in the check result, without
                // counting them as new downloadable items or parse errors.
                let unsupported: Vec<&VideoDetail> = owned[outcome_index]
                    .iter()
                    .map(|&candidate_index| &outcome.candidates[candidate_index])
                    .filter(|d| d.download_unsupported)
                    .collect();
                if !unsupported.is_empty() {
                    lines.push(format!(
                        "**{}** 发现 {} 个暂不支持下载的视频（仅支持站内播放）：",
                        outcome.display,
                        unsupported.len()
                    ));
                    for (i, d) in unsupported.iter().enumerate() {
                        let qual_tag = if d.quality.is_empty() {
                            String::new()
                        } else {
                            format!(" ({})", d.quality)
                        };
                        let reason = d
                            .error
                            .as_deref()
                            .unwrap_or("当前视频暂不支持下载（仅支持站内播放）");
                        lines.push(format!(
                            "{}. {}{} - {}：{}",
                            i + 1,
                            d.title,
                            qual_tag,
                            d.page_url,
                            reason
                        ));
                        self.events().emit_log(
                            "WARNING",
                            &format!(
                                "[暂不支持下载] {} #{}: {}{} - {}: {}",
                                outcome.display,
                                i + 1,
                                d.title,
                                qual_tag,
                                d.page_url,
                                reason
                            ),
                            Some(job_id),
                        );
                    }
                }
                if !lines.is_empty() {
                    check_notes.push(lines.join("\n"));
                }
            }
        }
        if let Some(last_outcome) = outcomes.last() {
            let done_so_far = live_progress
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .completed;
            let found_total: i64 = new_by_target
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .iter()
                .map(|(_, count)| *count)
                .sum();
            let mut scan_map = Map::new();
            scan_map.insert("mode".to_owned(), Value::String("targets".to_owned()));
            scan_map.insert("scanned".to_owned(), Value::from(done_so_far as i64));
            scan_map.insert("total".to_owned(), Value::from(total_targets as i64));
            scan_map.insert(
                "current_target".to_owned(),
                Value::String(last_outcome.display.clone()),
            );
            scan_map.insert("found_new".to_owned(), Value::from(found_total));
            self.events().emit_scan_status(job_id, &scan_map);
        }
        if promoted_items {
            self.events()
                .broadcast("job_items_changed", json!({"job_id": job_id}));
        }

        self.events().broadcast("overview_changed", json!({}));

        let err_count = target_error_count;
        if err_count > 0 {
            let msg = if error_summaries.is_empty() {
                format!("{err_count} 个目标检查失败，可查看目标列表或实时日志")
            } else {
                format!(
                    "{err_count} 个目标检查失败：{}",
                    error_summaries
                        .iter()
                        .take(3)
                        .cloned()
                        .collect::<Vec<_>>()
                        .join("；")
                )
            };
            let mut fields = Map::new();
            fields.insert("error_message".to_owned(), Value::String(msg.clone()));
            self.repo().update_job(job_id, &fields).await?;
            self.events().emit_log("WARNING", &msg, Some(job_id));
        }

        let target_by_key_map = target_by_new_key
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone();
        let checked_gaps_set = checked_gaps
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone();
        let scanned_new_set = scanned_new_targets
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone();

        if cancel.is_cancelled() {
            if auto_download && (!scanned_new_set.is_empty() || !target_by_key_map.is_empty()) {
                let _ = self
                    .repo()
                    .reconcile_download_gaps(
                        job_id,
                        &target_by_key_map,
                        &checked_gaps_set,
                        false,
                        Some(&scanned_new_set),
                    )
                    .await;
            }
            return Ok(());
        }

        let new_by_vec = new_by_target
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone();
        if auto_download {
            let (resumed_ids, parse_specs, resumed_qualities) = self
                .prepare_resume_items(hist_arc.as_slice(), params, settings)
                .await?;
            item_qual_map.extend(resumed_qualities);
            let mut pipeline_ids = resumed_ids;
            pipeline_ids.extend(pending_upload_ids.iter().copied());
            pipeline_ids.extend(new_item_ids.iter().copied());

            if !pipeline_ids.is_empty() {
                self.events().clear_scan_status(job_id);
                let mut auto_display_names = HashMap::new();
                for t in &targets {
                    let u = json_str(t, "username").trim();
                    let dn = json_str(t, "display_name").trim();
                    if !u.is_empty() && !dn.is_empty() {
                        auto_display_names.insert(u.to_owned(), dn.to_owned());
                    }
                }
                let opts = PipelineOptions {
                    auto_upload,
                    redownload: json_bool(params, "redownload"),
                    preferred_qualities: quality_set(Some(&settings.preferred_quality)),
                    item_preferred_qualities: Some(item_qual_map),
                    allow_reparse_retry: true,
                    parse_specs: if parse_specs.is_empty() {
                        None
                    } else {
                        Some(parse_specs)
                    },
                    include_keywords: None,
                    exclude_keywords: None,
                    on_detail_parsed: None,
                    require_detail_for_skipped: false,
                    uploader_display_names: auto_display_names,
                };
                let res = self
                    .run_download_upload_pipeline(job_id, pipeline_ids, settings, ctx, opts)
                    .await;
                if !target_by_key_map.is_empty() || !checked_gaps_set.is_empty() {
                    let _ = self
                        .repo()
                        .reconcile_download_gaps(
                            job_id,
                            &target_by_key_map,
                            &checked_gaps_set,
                            !cancel.is_cancelled(),
                            None,
                        )
                        .await;
                }
                if !cancel.is_cancelled() {
                    if !pending_upload_ids.is_empty() {
                        self.log_upload_recovery(job_id, &pending_upload_ids).await;
                    }
                    let uploaded_vec: Vec<(String, i64)> =
                        res.uploaded_by_uploader.into_iter().collect();
                    let failed_vec: Vec<(String, Vec<String>)> =
                        res.failed_urls_by_uploader.into_iter().collect();
                    let (title, body) =
                        build_auto_update_report(&new_by_vec, &uploaded_vec, &failed_vec);
                    if !new_by_vec.is_empty()
                        || !uploaded_vec.is_empty()
                        || !failed_vec.is_empty()
                        || (settings.notify_if_no_updates && err_count == 0 && total_targets > 0)
                    {
                        tokio::select! {
                            _ = cancel.cancelled() => {}
                            _ = send_serverchan(&title, &body, settings, false) => {}
                        }
                    }
                }
            } else {
                if !checked_gaps_set.is_empty() {
                    let _ = self
                        .repo()
                        .reconcile_download_gaps(
                            job_id,
                            &target_by_key_map,
                            &checked_gaps_set,
                            true,
                            None,
                        )
                        .await;
                }
                if err_count == 0 && total_targets > 0 {
                    self.events()
                        .emit_log("INFO", "本次自动追更未发现新视频。", Some(job_id));
                    if settings.notify_if_no_updates {
                        let (title, body) = build_auto_update_report(&[], &[], &[]);
                        tokio::select! {
                            _ = cancel.cancelled() => {}
                            _ = send_serverchan(&title, &body, settings, false) => {}
                        }
                    }
                }
            }
        } else {
            let total_new: i64 = new_by_vec.iter().map(|(_, c)| *c).sum();
            let mut fields = Map::new();
            fields.insert("total_items".to_owned(), Value::from(total_new));
            fields.insert("done_items".to_owned(), Value::from(total_new));
            // #30: always overwrite the export text for check_updates, even
            // when this rescan found nothing, so a previous round's links can
            // never be exported from a zero-result check.
            fields.insert(
                "export_text".to_owned(),
                Value::String(check_notes.join("\n\n")),
            );
            if let Some(updated) = self.repo().update_job(job_id, &fields).await? {
                self.events()
                    .broadcast("job_updated", Value::Object(updated));
            }
            if total_new == 0 && err_count == 0 && total_targets > 0 {
                self.events()
                    .emit_log("INFO", "检查完成，未发现新视频。", Some(job_id));
            }
            let notification = check_notification(
                &check_notes,
                total_targets,
                err_count,
                settings.notify_if_no_updates && total_new == 0,
            );
            if let Some((title, body)) = notification {
                tokio::select! {
                    _ = cancel.cancelled() => {}
                    _ = send_serverchan(title, &body, settings, false) => {}
                }
            }
            if total_new > 0 {
                self.events().emit_log(
                    "INFO",
                    &format!("检查完成，共发现 {total_new} 个新视频。"),
                    Some(job_id),
                );
            }
        }
        Ok(())
    }

    // ------------------------------------------------------------------
    async fn log_upload_recovery(&self, job_id: i64, ids: &[i64]) {
        let Ok(items) = self.repo().get_job_items_by_ids(ids).await else {
            self.events().emit_log(
                "WARNING",
                "无法核对历史文件的补传结果，请查看任务明细",
                Some(job_id),
            );
            return;
        };
        let mut uploaded = 0;
        let mut failed = 0;
        for item in items.values() {
            match json_str(item, "status") {
                "done" => uploaded += 1,
                "failed" => failed += 1,
                _ => {}
            }
        }
        let remaining = ids.len() - uploaded - failed;
        self.events().emit_log(
            if uploaded == ids.len() {
                "INFO"
            } else {
                "WARNING"
            },
            &format!(
                "历史文件补传结果：成功 {uploaded} 个，待处理 {remaining} 个，失败 {failed} 个。"
            ),
            Some(job_id),
        );
    }

    // 5. baseline_sync
    // ------------------------------------------------------------------
    pub(crate) async fn exec_baseline_sync(
        &self,
        job_id: i64,
        params: &Map<String, Value>,
        settings: &RuntimeSettings,
        ctx: &Arc<TaskHttpContext>,
    ) -> anyhow::Result<()> {
        let cancel = ctx.cancel_flag();
        let xh_ctx = self.current_xh_ctx();
        let target_id = json_i64(params, "target_id");
        let Some(target) = self.repo().get_target(target_id).await? else {
            anyhow::bail!("监控目标不存在");
        };
        let tsite = normalize_site(json_str(&target, "site"));
        let site_ctx = self.ctx_for_site(ctx, &xh_ctx, &tsite);
        let uname = json_str(&target, "username").to_owned();
        let utype = json_str(&target, "target_type").trim().to_lowercase();
        let is_self_col = utype == "liked" || (tsite == "xhamster" && utype == "favorites");
        let default_uploader = if utype == "liked" {
            "My_Liked".to_owned()
        } else if tsite == "xhamster" && utype == "favorites" {
            "My_Favorites".to_owned()
        } else {
            uname.clone()
        };
        let pages_spec = json_str(params, "pages").trim().to_owned();
        // Only a natural "all pages" baseline scan can learn the list length;
        // an explicit page selection must never overwrite `known_pages`.
        let natural_pages = parse_page_specs(Some(pages_spec.as_str()))
            .ok()
            .flatten()
            .is_none();
        let list_url = build_target_list_url(
            if uname == "_currentUser_" {
                None
            } else {
                Some(&uname)
            },
            &utype,
            &tsite,
            false,
        );

        let display_name_slot = Arc::new(Mutex::new(json_str(&target, "display_name").to_owned()));
        let on_profile: OnProfileCallback = {
            let repo = self.repo().clone();
            let dn_slot = display_name_slot.clone();
            Arc::new(move |avatar: String, dn: String| {
                let repo = repo.clone();
                let dn_slot = dn_slot.clone();
                Box::pin(async move {
                    if !dn.is_empty() {
                        *dn_slot.lock().unwrap_or_else(|p| p.into_inner()) = dn.clone();
                    }
                    let _ = repo.update_target_profile(target_id, &avatar, &dn).await;
                })
            })
        };

        let page_errors: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
        let on_error: OnErrorCallback = {
            let errs = page_errors.clone();
            Arc::new(move |msg: String| {
                errs.lock().unwrap_or_else(|p| p.into_inner()).push(msg);
            })
        };

        let identity = Arc::new(Mutex::new((default_uploader, utype.clone())));
        let saved_count = Arc::new(Mutex::new(0i64));
        let on_page: OnPageCallback = {
            let mgr = self.clone();
            let tsite = tsite.clone();
            let identity = identity.clone();
            let dn_slot = display_name_slot.clone();
            let saved_count = saved_count.clone();
            Arc::new(move |page_videos: Vec<ListedVideo>| {
                let mgr = mgr.clone();
                let tsite = tsite.clone();
                let (default_uploader, utype) =
                    identity.lock().unwrap_or_else(|p| p.into_inner()).clone();
                let dn_slot = dn_slot.clone();
                let saved_count = saved_count.clone();
                Box::pin(async move {
                    let cur_dn = dn_slot.lock().unwrap_or_else(|p| p.into_inner()).clone();
                    let records: Vec<VideoUpsert> = page_videos
                        .iter()
                        .map(|lv| VideoUpsert {
                            viewkey: lv.viewkey.clone(),
                            site: tsite.clone(),
                            title: lv.title.clone(),
                            uploader: default_uploader.clone(),
                            uploader_display_name: cur_dn.clone(),
                            target_type: utype.clone(),
                            video_page_url: lv.url.clone(),
                            status: "baseline".to_owned(),
                            published_at: lv.published_at.clone(),
                            duration_seconds: lv.duration_seconds,
                            ..VideoUpsert::default()
                        })
                        .collect();
                    let count = mgr.repo().save_baseline_page(records).await?;
                    let total = {
                        let mut guard = saved_count.lock().unwrap_or_else(|p| p.into_inner());
                        *guard += count as i64;
                        *guard
                    };
                    let fields = Map::from_iter([
                        ("total_items".to_owned(), json!(total)),
                        ("done_items".to_owned(), json!(total)),
                    ]);
                    if let Some(updated) = mgr.repo().update_job(job_id, &fields).await? {
                        mgr.events()
                            .broadcast("job_updated", Value::Object(updated));
                    }
                    Ok(())
                })
            })
        };

        let known_pages_hint = Some(json_i64(&target, "known_pages")).filter(|&p| p > 0);
        let on_pages_discovered: OnPagesDiscoveredCallback = {
            let repo = self.repo().clone();
            Arc::new(move |pages: i64| {
                let repo = repo.clone();
                Box::pin(async move {
                    let _ = repo.update_target_known_pages(target_id, pages).await;
                })
            })
        };

        let scan_opts = ScanListOptions {
            target_type: Some(utype.clone()),
            pages_spec: (!pages_spec.is_empty()).then_some(pages_spec),
            catch_up: false,
            delay_min: settings.page_delay_min,
            delay_max: settings.page_delay_max,
            page_concurrency: settings.max_concurrent_list_pages.max(1) as usize,
            timeout: settings.request_timeout,
            profile_username: (!is_self_col).then_some(uname.clone()),
            on_profile: Some(on_profile),
            on_page: Some(on_page),
            on_page_progress: Some(self.scan_progress(job_id, &identity, None, 0)),
            on_pages_discovered: natural_pages.then_some(on_pages_discovered),
            known_pages_hint,
            on_canonical_target: (!is_self_col)
                .then(|| self.scan_canonical_target(&identity, Some(target_id), &page_errors)),
            on_error: Some(on_error),
            include_bound_user: true,
            include_shorts: true,
            ..ScanListOptions::default()
        };

        scan_list_pages(&site_ctx, &list_url, &settings.selectors, scan_opts).await;
        self.events().clear_scan_status(job_id);
        if cancel.is_cancelled() {
            return Ok(());
        }

        let errs = page_errors
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone();
        let err_msg = if errs.is_empty() {
            String::new()
        } else {
            format!(
                "基线扫描未完成：{}",
                errs.iter().take(3).cloned().collect::<Vec<_>>().join("；")
            )
        };
        self.repo()
            .mark_target_checked(target_id, 0, &err_msg, Some(&[]))
            .await?;
        let total = *saved_count.lock().unwrap_or_else(|p| p.into_inner());
        let fields = Map::from_iter([
            ("total_items".to_owned(), json!(total)),
            ("done_items".to_owned(), json!(total)),
            ("error_message".to_owned(), json!(err_msg)),
        ]);
        if let Some(updated) = self.repo().update_job(job_id, &fields).await? {
            self.events()
                .broadcast("job_updated", Value::Object(updated));
        }
        self.events().broadcast("history_changed", json!({}));
        self.events().broadcast("targets_changed", json!({}));
        self.events().broadcast("overview_changed", json!({}));
        if !err_msg.is_empty() {
            anyhow::bail!("{err_msg}");
        }
        self.events().emit_log(
            "INFO",
            &format!("基线初始化完成：共记录 {total} 条视频。"),
            Some(job_id),
        );
        Ok(())
    }

    // ------------------------------------------------------------------
    // 6. enrich_metadata
    // ------------------------------------------------------------------
    pub(crate) async fn exec_enrich_metadata(
        &self,
        job_id: i64,
        params: &Map<String, Value>,
        settings: &RuntimeSettings,
        ctx: &Arc<TaskHttpContext>,
    ) -> anyhow::Result<()> {
        let cancel = ctx.cancel_flag();
        let xh_ctx = self.current_xh_ctx();
        let site_filter = {
            let raw = json_str(params, "site").trim();
            if raw.is_empty() {
                String::new()
            } else {
                normalize_site(raw)
            }
        };
        let resumed = params.get("resume_mode").and_then(Value::as_str) == Some("enrich");
        if resumed {
            self.repo().reconcile_metadata_job_items(job_id).await?;
        }
        let remaining = self
            .repo()
            .count_baseline_metadata_candidates(&site_filter, resumed.then_some(job_id))
            .await?;
        if remaining == 0 {
            self.events()
                .emit_log("INFO", "没有需要补全元数据的基线视频。", Some(job_id));
            return Ok(());
        }
        let existing_total = if resumed {
            self.repo()
                .list_job_items(job_id, None)
                .await?
                .iter()
                .filter(|it| matches!(json_str(it, "status"), "done" | "skipped"))
                .count() as i64
        } else {
            0
        };
        let total = existing_total + remaining;
        self.events().emit_log(
            "INFO",
            &format!("开始补全 {remaining} 条基线视频的画质和文件大小..."),
            Some(job_id),
        );
        let mut run_fields = Map::new();
        run_fields.insert("status".to_owned(), Value::String("running".to_owned()));
        run_fields.insert("total_items".to_owned(), Value::from(total));
        if let Ok(Some(updated)) = self.repo().update_job(job_id, &run_fields).await {
            self.events()
                .broadcast("job_updated", Value::Object(updated));
        }

        let size_limit = (settings.max_concurrent_video_details.max(1) as usize).min(20);
        let size_sem = Arc::new(Semaphore::new(size_limit));
        let chunk_size =
            ((settings.max_concurrent_video_details.max(1) as usize) * 2).clamp(20, 50);

        let mut completed_count = 0usize;
        let mut detail_failures = 0usize;
        let mut size_failures = 0usize;
        let mut skipped_count = 0usize;
        let mut processed: i64 = 0;

        let passes: Vec<bool> = if resumed {
            vec![true, false]
        } else {
            vec![false]
        };
        'outer: for existing_only in passes {
            let mut cursor: Option<(String, String)> = None;
            while processed < remaining && !cancel.is_cancelled() {
                let batch_limit = (remaining - processed).min(300);
                let candidates = self
                    .repo()
                    .list_baseline_metadata_candidates(&BaselineCandidateQuery {
                        limit: batch_limit,
                        site: site_filter.clone(),
                        resume_job_id: resumed.then_some(job_id),
                        site_only: false,
                        after: cursor.clone(),
                        existing_only: Some(existing_only),
                    })
                    .await?;
                if candidates.is_empty() || cancel.is_cancelled() {
                    break;
                }
                if let Some(last) = candidates.last() {
                    cursor = Some((
                        json_str(last, "created_at").to_owned(),
                        json_str(last, "viewkey").to_owned(),
                    ));
                }

                let item_ids_by_vk: HashMap<String, i64> = if existing_only {
                    candidates
                        .iter()
                        .map(|row| {
                            (
                                json_str(row, "viewkey").to_owned(),
                                json_i64(row, "item_id"),
                            )
                        })
                        .collect()
                } else {
                    let specs: Vec<JobItemInput> = candidates
                        .iter()
                        .map(|c| {
                            let csite = candidate_site(c);
                            JobItemInput {
                                site: csite,
                                viewkey: json_str(c, "viewkey").to_owned(),
                                title: json_str(c, "title").to_owned(),
                                uploader: json_str(c, "uploader").to_owned(),
                                target_type: {
                                    let t = json_str(c, "target_type");
                                    if t.is_empty() {
                                        "model".to_owned()
                                    } else {
                                        t.to_owned()
                                    }
                                },
                                page_url: json_str(c, "video_page_url").to_owned(),
                                quality: json_str(c, "quality").to_owned(),
                                status: "pending".to_owned(),
                                ..JobItemInput::default()
                            }
                        })
                        .collect();
                    let inserted = self
                        .repo()
                        .add_job_items_batch_opts(job_id, &specs, 200, true)
                        .await?;
                    self.events()
                        .broadcast("job_items_changed", json!({"job_id": job_id}));
                    inserted
                        .iter()
                        .map(|r| (json_str(r, "viewkey").to_owned(), json_i64(r, "id")))
                        .collect()
                };

                for (offset, batch) in candidates.chunks(chunk_size).enumerate() {
                    if cancel.is_cancelled() {
                        break 'outer;
                    }
                    let start = (processed as usize) + offset * chunk_size;
                    let mut by_site: HashMap<String, Vec<(String, i64, i64)>> = HashMap::new();
                    for (idx, cand) in batch.iter().enumerate() {
                        let csite = candidate_site(cand);
                        let page_url = json_str(cand, "video_page_url").to_owned();
                        by_site.entry(csite).or_default().push((
                            page_url,
                            0,
                            (start + idx + 1) as i64,
                        ));
                    }

                    let mut details: Vec<VideoDetail> = Vec::new();
                    let fetch_opts = DetailFetchOptions {
                        skip_dom: true,
                        xh_preferred_codec: settings.xh_preferred_codec.clone(),
                        timeout: Some(settings.request_timeout),
                        ..DetailFetchOptions::default()
                    };
                    for (csite, items) in by_site {
                        let site_ctx = self.ctx_for_site(ctx, &xh_ctx, &csite);
                        let fetched = fetch_video_details_batch(
                            &site_ctx,
                            &items,
                            &settings.selectors,
                            &fetch_opts,
                            settings.max_concurrent_video_details.max(1) as usize,
                        )
                        .await;
                        details.extend(fetched);
                    }
                    if cancel.is_cancelled() {
                        break 'outer;
                    }

                    let detail_by_vk: HashMap<String, VideoDetail> = details
                        .into_iter()
                        .filter(|d| !d.viewkey.is_empty())
                        .map(|d| (d.viewkey.clone(), d))
                        .collect();

                    let mut ready: Vec<(Map<String, Value>, VideoDetail, String)> = Vec::new();
                    let mut updates: Vec<BaselineMetadataUpdate> = Vec::new();
                    for cand in batch {
                        let vk = json_str(cand, "viewkey");
                        let Some(&iid) = item_ids_by_vk.get(vk) else {
                            continue;
                        };
                        let csite = candidate_site(cand);
                        let detail = detail_by_vk.get(vk);
                        if detail.and_then(|d| d.error.as_deref()) == Some("操作已取消") {
                            continue;
                        }
                        if let Some(d) = detail
                            && (d.filtered_out
                                || (d.download_url.as_deref().is_none_or(str::is_empty)
                                    && d.error.as_deref() == Some("404 无效/已删除视频")))
                        {
                            skipped_count += 1;
                            updates.push(BaselineMetadataUpdate {
                                item_id: iid,
                                viewkey: vk.to_owned(),
                                status: "skipped".to_owned(),
                                quality: None,
                                file_size: None,
                                published_at: None,
                                duration_seconds: None,
                                mark_unavailable: true,
                                error_message: d
                                    .error
                                    .clone()
                                    .unwrap_or_else(|| "已跳过".to_owned()),
                            });
                            continue;
                        }
                        let Some(d) = detail
                            .filter(|d| d.download_url.as_deref().is_some_and(|u| !u.is_empty()))
                        else {
                            detail_failures += 1;
                            let err = detail
                                .and_then(|d| d.error.clone())
                                .unwrap_or_else(|| "详情页未返回结果".to_owned());
                            updates.push(BaselineMetadataUpdate {
                                item_id: iid,
                                viewkey: vk.to_owned(),
                                status: "failed".to_owned(),
                                quality: None,
                                file_size: None,
                                published_at: None,
                                duration_seconds: None,
                                mark_unavailable: false,
                                error_message: if err.is_empty() {
                                    "没有可用媒体地址".to_owned()
                                } else {
                                    err
                                },
                            });
                            continue;
                        };
                        ready.push((cand.clone(), d.clone(), csite));
                    }

                    if cancel.is_cancelled() {
                        break 'outer;
                    }

                    let probe_override = self.deps_snapshot().probe_size_override;
                    let mut probe_handles = Vec::with_capacity(ready.len());
                    for (cand, detail, csite) in ready {
                        let sem_c = size_sem.clone();
                        let cancel_c = cancel.clone();
                        let settings_c = settings.clone();
                        let site_ctx = self.ctx_for_site(ctx, &xh_ctx, &csite);
                        let probe_override = probe_override.clone();
                        probe_handles.push(tokio::spawn(async move {
                            let dl_url = detail.download_url.as_deref().unwrap_or("");
                            if csite == "xhamster" || is_hls_url(dl_url) {
                                return (cand, detail, None, false, true, 0u16);
                            }
                            let permit = tokio::select! {
                                _ = cancel_c.cancelled() => {
                                    return (cand, detail, None, true, false, 0u16);
                                }
                                permit = sem_c.acquire_owned() => permit,
                            };
                            let Ok(_permit) = permit else {
                                return (cand, detail, None, true, false, 0u16);
                            };
                            if cancel_c.is_cancelled() {
                                return (cand, detail, None, true, false, 0u16);
                            }
                            let (size, status_val) = if let Some(hook) = probe_override {
                                hook(dl_url.to_owned()).await
                            } else {
                                let cookie = site_ctx.cookie_string(true);
                                let referer = if detail.referer_url.is_empty() {
                                    detail.page_url.as_str()
                                } else {
                                    detail.referer_url.as_str()
                                };
                                let proxy = settings_c.normalized_proxy();
                                let opts = ProbeDownloadOptions {
                                    referer_url: referer,
                                    cookie_str: &cookie,
                                    proxy_url: proxy.as_deref(),
                                    timeout: Some(Duration::from_secs_f64(
                                        settings_c.request_timeout.max(5.0),
                                    )),
                                    site: Some(csite.as_str()),
                                };
                                let mut status_out = None;
                                let size =
                                    probe_download_size(dl_url, &opts, Some(&mut status_out)).await;
                                (size, status_out)
                            };
                            (
                                cand,
                                detail,
                                size,
                                cancel_c.is_cancelled(),
                                false,
                                status_val.unwrap_or(0),
                            )
                        }));
                    }

                    for h in probe_handles {
                        let Ok((cand, detail, file_size, was_cancelled, is_hls, probe_status)) =
                            h.await
                        else {
                            continue;
                        };
                        if was_cancelled || cancel.is_cancelled() {
                            continue;
                        }
                        let vk = json_str(&cand, "viewkey");
                        let Some(&iid) = item_ids_by_vk.get(vk) else {
                            continue;
                        };
                        let quality_val = detail.quality.trim().to_owned();
                        let (status_val, err_msg) = if is_hls {
                            if !quality_val.is_empty() {
                                completed_count += 1;
                                ("done".to_owned(), String::new())
                            } else {
                                detail_failures += 1;
                                ("failed".to_owned(), "无法解析视频画质".to_owned())
                            }
                        } else if file_size.is_some_and(|s| s > 0) {
                            completed_count += 1;
                            ("done".to_owned(), String::new())
                        } else if matches!(probe_status, 404 | 410) && !quality_val.is_empty() {
                            skipped_count += 1;
                            (
                                "skipped".to_owned(),
                                format!("画质已保存，但源站媒体文件已失效 (HTTP {probe_status})"),
                            )
                        } else {
                            size_failures += 1;
                            (
                                "failed".to_owned(),
                                "画质已保存，但无法确认媒体文件大小".to_owned(),
                            )
                        };
                        updates.push(BaselineMetadataUpdate {
                            item_id: iid,
                            viewkey: vk.to_owned(),
                            status: status_val.clone(),
                            quality: Some(quality_val),
                            file_size: Some(file_size.unwrap_or(0) as i64),
                            published_at: Some(detail.published_at.trim().to_owned()),
                            duration_seconds: Some(detail.duration_seconds.max(0)),
                            mark_unavailable: status_val == "skipped",
                            error_message: err_msg,
                        });
                    }

                    if cancel.is_cancelled() {
                        break 'outer;
                    }
                    self.repo().apply_baseline_metadata_batch(&updates).await?;
                    if let Ok(Some(refreshed)) = self
                        .repo()
                        .recalculate_job_counts(job_id, false, total)
                        .await
                        && !cancel.is_cancelled()
                    {
                        self.events()
                            .broadcast("job_updated", Value::Object(refreshed));
                        self.events()
                            .broadcast("job_items_changed", json!({"job_id": job_id}));
                    }
                }
                processed += candidates.len() as i64;
            }
        }

        if cancel.is_cancelled() {
            self.events().emit_log(
                "INFO",
                &format!("元数据补全已取消：已完成 {completed_count} 条，其余条目已批量取消。"),
                Some(job_id),
            );
            return Ok(());
        }

        self.events().broadcast("history_changed", json!({}));
        self.events().broadcast("overview_changed", json!({}));
        self.events().emit_log(
            "INFO",
            &format!(
                "基线元数据补全完成：成功 {completed_count}，跳过 {skipped_count}，解析失败 {detail_failures}，探测大小失败 {size_failures}。"
            ),
            Some(job_id),
        );
        Ok(())
    }

    // ------------------------------------------------------------------
    // 7. exec_resume_job_items & retry_items
    // ------------------------------------------------------------------
    pub(crate) async fn exec_resume_job_items(
        &self,
        job_id: i64,
        params: &Map<String, Value>,
        settings: &RuntimeSettings,
        ctx: &Arc<TaskHttpContext>,
    ) -> anyhow::Result<()> {
        let xh_ctx = self.current_xh_ctx();
        let pending = self.repo().list_job_items(job_id, Some("pending")).await?;
        let (item_ids, parse_specs, item_qualities) = self
            .prepare_resume_items(&pending, params, settings)
            .await?;
        let parse_note = if parse_specs.is_empty() {
            String::new()
        } else {
            format!("（其中 {} 条按需流式解析）", parse_specs.len())
        };
        self.events().emit_log(
            "INFO",
            &format!(
                "已入队 {} 条重试/续传项{parse_note}，开始下载与上传...",
                item_ids.len()
            ),
            Some(job_id),
        );
        let linkage_cb = if params
            .get("urls")
            .and_then(Value::as_array)
            .is_some_and(|a| !a.is_empty())
        {
            self.url_creator_linkage_handler(job_id, params, settings, ctx, &xh_ctx)
        } else {
            None
        };
        let require_detail = linkage_cb.is_some();
        let opts = PipelineOptions {
            auto_upload: effective_auto_upload(params, settings),
            redownload: json_bool(params, "redownload"),
            preferred_qualities: None,
            item_preferred_qualities: Some(item_qualities),
            allow_reparse_retry: true,
            parse_specs: if parse_specs.is_empty() {
                None
            } else {
                Some(parse_specs)
            },
            include_keywords: split_csv_set(params.get("keywords").and_then(Value::as_str), true),
            exclude_keywords: split_csv_set(
                params.get("exclude_keywords").and_then(Value::as_str),
                true,
            ),
            on_detail_parsed: linkage_cb,
            require_detail_for_skipped: require_detail,
            uploader_display_names: HashMap::new(),
        };
        self.run_download_upload_pipeline(job_id, item_ids, settings, ctx, opts)
            .await;
        Ok(())
    }

    pub(crate) async fn exec_retry_items(
        &self,
        job_id: i64,
        params: &Map<String, Value>,
        settings: &RuntimeSettings,
        ctx: &Arc<TaskHttpContext>,
    ) -> anyhow::Result<()> {
        let source_job_id = json_i64(params, "source_job_id");
        let source_items = self.repo().list_job_items(source_job_id, None).await?;
        let mut retryable: Vec<Map<String, Value>> = source_items
            .into_iter()
            .filter(|it| {
                matches!(
                    json_str(it, "status"),
                    "failed"
                        | "cancelled"
                        | "pending"
                        | "downloading"
                        | "remuxing"
                        | "downloaded"
                        | "uploading"
                )
            })
            .collect();
        if retryable.is_empty() {
            self.events().emit_log(
                "INFO",
                &format!("源任务 #{source_job_id} 没有可重试/续传的条目。"),
                Some(job_id),
            );
            return Ok(());
        }
        let temp_root = self.env().temp_dir();
        let retryable_clone = retryable.clone();
        let checkpoints = tokio::task::spawn_blocking(move || {
            super::helpers::build_resume_item_resets(&retryable_clone, &temp_root)
        })
        .await
        .unwrap_or_default();
        retryable.sort_by_key(|it| {
            let iid = json_i64(it, "id");
            let has_cp = checkpoints
                .get(&iid)
                .and_then(|p| p.get("bytes_downloaded"))
                .and_then(Value::as_i64)
                .unwrap_or(0)
                > 0;
            !has_cp
        });
        let auto_upload = effective_auto_upload(params, settings);
        let cancelled = ctx.is_cancelled();
        let mut seen = HashSet::new();
        let mut item_specs = Vec::new();
        for old in &retryable {
            let vk = json_str(old, "viewkey");
            let url = json_str(old, "page_url");
            let key = item_key(vk, url);
            if !key.is_empty() && !seen.insert(key) {
                continue;
            }
            let iid = json_i64(old, "id");
            let cp = checkpoints.get(&iid);
            let tp = cp
                .and_then(|p| p.get("temp_path"))
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_owned();
            let dl_b = cp
                .and_then(|p| p.get("bytes_downloaded"))
                .and_then(Value::as_i64)
                .unwrap_or(0);
            let opt_in = old.get("upload_requested").and_then(Value::as_i64);
            let wanted_upload = auto_upload
                && match opt_in {
                    Some(v) => v != 0,
                    None => params.get("auto_upload").and_then(Value::as_bool) == Some(true),
                };
            item_specs.push(JobItemInput {
                site: item_site(old),
                viewkey: vk.to_owned(),
                title: json_str(old, "title").to_owned(),
                uploader: json_str(old, "uploader").to_owned(),
                target_type: json_str(old, "target_type").to_owned(),
                page_url: url.to_owned(),
                download_url: json_str(old, "download_url").to_owned(),
                referer_url: {
                    let r = json_str(old, "referer_url");
                    if r.is_empty() {
                        url.to_owned()
                    } else {
                        r.to_owned()
                    }
                },
                quality: json_str(old, "quality").to_owned(),
                status: if cancelled {
                    "cancelled".to_owned()
                } else {
                    "pending".to_owned()
                },
                temp_path: tp,
                local_path: json_str(old, "local_path").to_owned(),
                bytes_downloaded: dl_b,
                bytes_total: json_i64(old, "bytes_total"),
                upload_requested: Some(wanted_upload),
                error_message: if cancelled {
                    "已取消".to_owned()
                } else {
                    String::new()
                },
                published_at: json_str(old, "published_at").to_owned(),
                duration_seconds: json_i64(old, "duration_seconds"),
                video_format: json_str(old, "video_format").to_owned(),
            });
        }
        self.repo().add_job_items_batch(job_id, &item_specs).await?;
        self.events()
            .broadcast("job_items_changed", json!({"job_id": job_id}));
        if let Ok(Some(updated)) = self.repo().recalculate_job_counts(job_id, false, 0).await {
            self.events()
                .broadcast("job_updated", Value::Object(updated));
        }
        self.exec_resume_job_items(job_id, params, settings, ctx)
            .await
    }

    // ------------------------------------------------------------------
    // 8. resume_temp
    // ------------------------------------------------------------------
    pub(crate) async fn exec_resume_temp(
        &self,
        job_id: i64,
        params: &Map<String, Value>,
        settings: &RuntimeSettings,
        ctx: &Arc<TaskHttpContext>,
    ) -> anyhow::Result<()> {
        let rescan = params.get("resume_mode").and_then(Value::as_str) == Some("rescan");
        let historical_items = if rescan {
            self.repo().list_job_items(job_id, None).await?
        } else {
            Vec::new()
        };
        let mut handled: HashSet<String> = historical_items
            .iter()
            .map(|it| json_str(it, "viewkey").to_owned())
            .filter(|k| !k.is_empty())
            .collect();
        let (mut item_ids, mut parse_specs, mut preferred_by_item) = self
            .prepare_resume_items(&historical_items, params, settings)
            .await?;

        let mgr_c = self.clone();
        let mut temp_files = tokio::task::spawn_blocking(move || mgr_c.list_temp_files())
            .await
            .unwrap_or_default();
        if temp_files.is_empty() && item_ids.is_empty() {
            self.events()
                .emit_log("INFO", "没有找到可续传的临时文件。", Some(job_id));
            return Ok(());
        }

        let auto_upload =
            effective_auto_upload(params, settings) && (rescan || settings.uploader_enabled);
        let qualities = ResumeQualities::load(self, params, settings).await?;
        temp_files.sort_by_key(|tf| (!tf.verified_checkpoint, std::cmp::Reverse(tf.size_bytes)));

        for tf in temp_files {
            let vkey = tf.viewkey.clone();
            if vkey.is_empty() || !handled.insert(vkey.clone()) {
                continue;
            }
            let prior = self
                .repo()
                .find_temp_job_item(&vkey, &tf.path)
                .await?
                .unwrap_or_default();
            let original_opt_in = match prior.get("upload_requested").and_then(Value::as_i64) {
                Some(v) => v != 0,
                None => {
                    let raw_pj = json_str(&prior, "params_json");
                    serde_json::from_str::<Value>(raw_pj)
                        .ok()
                        .and_then(|v| v.get("auto_upload").and_then(Value::as_bool))
                        .unwrap_or(false)
                }
            };
            let tf_site = normalize_site(if !json_str(&prior, "site").is_empty() {
                json_str(&prior, "site")
            } else {
                &tf.site
            });
            let folder = tf.folder.clone();
            let mut is_temp_xh_short = false;
            let (utype, uploader) = if tf_site == "xhamster" {
                let mut base_folder = folder.clone();
                if folder.to_lowercase().ends_with("/shorts") {
                    base_folder = folder[..folder.len() - "/shorts".len()].to_owned();
                    is_temp_xh_short = true;
                }
                if base_folder.eq_ignore_ascii_case("my_favorites") {
                    ("favorites".to_owned(), "My_Favorites".to_owned())
                } else {
                    ("creator".to_owned(), base_folder)
                }
            } else if folder.to_lowercase().ends_with("_favorites") {
                (
                    "favorites".to_owned(),
                    folder[..folder.len() - "_favorites".len()].to_owned(),
                )
            } else if folder.eq_ignore_ascii_case("my_liked_videos") {
                ("liked".to_owned(), folder)
            } else {
                ("model".to_owned(), folder)
            };

            let title = {
                let pt = json_str(&prior, "title").trim();
                if !pt.is_empty() {
                    pt.to_owned()
                } else {
                    let stripped = tf
                        .name
                        .rsplit_once('[')
                        .map(|(left, _)| left.trim())
                        .unwrap_or("");
                    if !stripped.is_empty() {
                        stripped.to_owned()
                    } else {
                        vkey.clone()
                    }
                }
            };
            let raw_prior_url = json_str(&prior, "page_url");
            let page_url = if raw_prior_url.is_empty() && is_temp_xh_short {
                build_xhamster_short_page_url(&vkey)
            } else {
                safe_video_page_url(
                    (!raw_prior_url.is_empty()).then_some(raw_prior_url),
                    &tf_site,
                    &vkey,
                )
            };
            let quality = if !tf.quality.is_empty() {
                tf.quality.clone()
            } else {
                json_str(&prior, "quality").to_owned()
            };
            let final_uploader = if !json_str(&prior, "uploader").is_empty() {
                json_str(&prior, "uploader").to_owned()
            } else {
                uploader
            };
            let final_type = if !json_str(&prior, "target_type").is_empty() {
                json_str(&prior, "target_type").to_owned()
            } else {
                utype
            };
            let dl_url = json_str(&prior, "download_url").to_owned();
            let referer_url = {
                let r = json_str(&prior, "referer_url");
                if r.is_empty() {
                    page_url.clone()
                } else {
                    r.to_owned()
                }
            };
            let spec = JobItemInput {
                site: tf_site.clone(),
                viewkey: vkey.clone(),
                title,
                uploader: final_uploader.clone(),
                target_type: final_type.clone(),
                page_url: page_url.clone(),
                download_url: dl_url.clone(),
                referer_url,
                quality: quality.clone(),
                status: "pending".to_owned(),
                temp_path: tf.path.clone(),
                bytes_downloaded: tf.size_bytes as i64,
                upload_requested: Some(auto_upload && original_opt_in),
                published_at: json_str(&prior, "published_at").to_owned(),
                duration_seconds: json_i64(&prior, "duration_seconds"),
                video_format: if tf.name.ends_with(".hls") {
                    "hls".to_owned()
                } else {
                    json_str(&prior, "video_format").to_owned()
                },
                ..JobItemInput::default()
            };
            let rows = self.repo().add_job_items_batch(job_id, &[spec]).await?;
            if let Some(row) = rows.into_iter().next() {
                let iid = json_i64(&row, "id");
                item_ids.push(iid);
                let pref = qualities.resolve(
                    &tf_site,
                    &final_uploader,
                    &final_type,
                    &quality,
                    tf.verified_checkpoint,
                );
                preferred_by_item.insert(iid, pref);
                if dl_url.is_empty() && !page_url.is_empty() {
                    parse_specs.insert(
                        iid,
                        PendingParseSpec {
                            item_id: iid,
                            page_url,
                            page_num: 0,
                            item_num: 0,
                            default_uploader: final_uploader.clone(),
                            default_type: final_type.clone(),
                            group_by_uploader: false,
                            uploader_hint: Some((final_uploader, final_type)),
                            site: tf_site,
                        },
                    );
                }
                self.events().broadcast("item_updated", Value::Object(row));
            }
        }

        if let Ok(Some(updated)) = self.repo().recalculate_job_counts(job_id, false, 0).await {
            self.events()
                .broadcast("job_updated", Value::Object(updated));
        }
        if !item_ids.is_empty() {
            let opts = PipelineOptions {
                auto_upload,
                redownload: false,
                preferred_qualities: None,
                item_preferred_qualities: Some(preferred_by_item),
                allow_reparse_retry: true,
                parse_specs: if parse_specs.is_empty() {
                    None
                } else {
                    Some(parse_specs)
                },
                include_keywords: None,
                exclude_keywords: None,
                on_detail_parsed: None,
                require_detail_for_skipped: false,
                uploader_display_names: HashMap::new(),
            };
            self.run_download_upload_pipeline(job_id, item_ids, settings, ctx, opts)
                .await;
        }
        Ok(())
    }
}

fn interleave_targets_by_site(targets: Vec<Map<String, Value>>) -> Vec<Map<String, Value>> {
    if targets.len() <= 2 {
        return targets;
    }
    let mut site_order: Vec<String> = Vec::new();
    let mut buckets: HashMap<String, VecDeque<Map<String, Value>>> = HashMap::new();
    for target in targets {
        let site = normalize_site(json_str(&target, "site"));
        if !buckets.contains_key(&site) {
            site_order.push(site.clone());
        }
        buckets.entry(site).or_default().push_back(target);
    }
    if site_order.len() <= 1 {
        return site_order
            .into_iter()
            .next()
            .and_then(|s| buckets.remove(&s))
            .map(Vec::from)
            .unwrap_or_default();
    }
    let total: usize = buckets.values().map(VecDeque::len).sum();
    let mut interleaved = Vec::with_capacity(total);
    loop {
        let mut progressed = false;
        for site in &site_order {
            if let Some(queue) = buckets.get_mut(site)
                && let Some(item) = queue.pop_front()
            {
                interleaved.push(item);
                progressed = true;
            }
        }
        if !progressed {
            break;
        }
    }
    interleaved
}

fn candidate_site(candidate: &Map<String, Value>) -> String {
    let raw = json_str(candidate, "site").trim();
    if !raw.is_empty() {
        return normalize_site(raw);
    }
    if is_xhamster_url(Some(json_str(candidate, "video_page_url"))) {
        "xhamster".to_owned()
    } else {
        "pornhub".to_owned()
    }
}

#[cfg(test)]
mod resume_tests {
    use super::*;
    use crate::config::EnvSettings;
    use crate::db::repo::TargetUpsert;
    use crate::parsers::client::{CancelFlag, SiteHttpError};
    use crate::state::AppState;
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[tokio::test]
    async fn target_quality_is_site_scoped_and_explicit_job_quality_wins() {
        let state = AppState::lightweight(EnvSettings::default());
        state.db.connect().await.unwrap();
        for (site, kind, quality) in [
            ("pornhub", "model", "720p"),
            ("xhamster", "creator", "480p"),
        ] {
            let target = TargetUpsert::new("user")
                .with_site(site)
                .with_target_type(kind)
                .with_preferred_quality(quality);
            state.repo.upsert_target(&target).await.unwrap();
        }
        let settings = RuntimeSettings {
            preferred_quality: "1080p".to_owned(),
            ..RuntimeSettings::default()
        };
        let items = [
            json!({
                "id": 1, "status": "pending", "viewkey": "vk111",
                "uploader": "User", "target_type": "model",
            }),
            json!({
                "id": 2, "status": "pending", "viewkey": "xhTest1",
                "site": "xhamster", "uploader": "User", "target_type": "creator",
            }),
        ]
        .map(|value| value.as_object().unwrap().clone());
        let mut params = Map::new();
        let (_, _, qualities) = state
            .tasks
            .prepare_resume_items(&items, &params, &settings)
            .await
            .unwrap();
        assert_eq!(qualities[&1], quality_set(Some("720p")));
        assert_eq!(qualities[&2], quality_set(Some("480p")));
        params.insert("quality".to_owned(), json!("360p"));
        let (_, _, qualities) = state
            .tasks
            .prepare_resume_items(&items, &params, &settings)
            .await
            .unwrap();
        assert_eq!(qualities[&1], quality_set(Some("360p")));
        assert_eq!(qualities[&2], quality_set(Some("360p")));
        let rules = ResumeQualities::load(&state.tasks, &params, &settings)
            .await
            .unwrap();
        assert_eq!(
            rules.resolve("pornhub", "user", "model", "2160p", true),
            quality_set(Some("2160p"))
        );
        state.db.close().await.unwrap();
    }

    #[test]
    fn check_notifications_do_not_treat_scan_errors_as_no_updates() {
        assert!(check_notification(&[], 2, 1, true).is_none());
        assert!(check_notification(&[], 0, 0, true).is_none());
        assert!(check_notification(&[], 2, 0, false).is_none());
        assert!(check_notification(&[], 2, 0, true).is_some());
        let notes = ["one".to_owned(), "two".to_owned()];
        let (title, body) = check_notification(&notes, 3, 1, false).unwrap();
        assert_eq!(title, "PH-DL 更新检查汇总");
        assert_eq!(body, "one\n\n---\n\ntwo");
    }

    #[tokio::test]
    async fn zero_retries_makes_one_transport_attempt() {
        let state = AppState::lightweight(EnvSettings::default());
        let calls = Arc::new(AtomicUsize::new(0));
        let counter = calls.clone();
        state.tasks.set_parser_transport(Some(Arc::new(move |_| {
            counter.fetch_add(1, Ordering::SeqCst);
            Box::pin(async { Err(SiteHttpError::Request("test".to_owned())) })
        })));
        let settings = RuntimeSettings {
            max_retries_page_fetch: 0,
            retry_delay_base: 0.0,
            ..RuntimeSettings::default()
        };
        let ctx = state
            .tasks
            .build_http_ctx(&settings, CancelFlag::new(), 1, "pornhub")
            .unwrap();
        assert!(ctx.get("https://www.pornhub.com/").await.is_err());
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn interleave_targets_alternates_sites_while_preserving_per_site_order() {
        let make = |id: i64, site: &str| {
            let mut m = Map::new();
            m.insert("id".to_owned(), json!(id));
            m.insert("site".to_owned(), json!(site));
            m
        };
        let input = vec![
            make(1, "pornhub"),
            make(2, "pornhub"),
            make(3, "pornhub"),
            make(4, "xhamster"),
            make(5, "xhamster"),
        ];
        let out = interleave_targets_by_site(input);
        let ids: Vec<i64> = out.iter().map(|m| json_i64(m, "id")).collect();
        assert_eq!(ids, vec![1, 4, 2, 5, 3]);
    }
}
