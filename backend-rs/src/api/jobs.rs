//! Job list, detail pagination, live progress overlay, and deletion endpoints.

use std::collections::{HashMap, HashSet};
use std::sync::LazyLock;

use axum::Json;
use axum::extract::{Path, RawQuery, State};
use regex::Regex;
use serde::Deserialize;
use serde_json::{Map, Value, json};

use crate::db::repo::normalize_site;
use crate::error::{AppError, AppResult};
use crate::events::{EventBus, public_job_item};
use crate::parsers::list_scanner::{parse_page_specs, parse_page_video_specs};
use crate::parsers::pornhub::video::collect_video_urls;
use crate::state::AppState;

use super::{parse_bool_param, parse_i64_param, parse_query, query_get, query_validation_error};

static INVALID_USERNAME_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"[/\\:?#\s]").expect("invalid username regex"));

const ACTIVE_ITEM_STATUSES: [&str; 3] = ["downloading", "remuxing", "uploading"];
const JOB_PAGINATION_THRESHOLD: i64 = 500;

fn default_source_mode() -> String {
    "target".to_owned()
}
fn default_site() -> String {
    "pornhub".to_owned()
}
fn default_target_type() -> String {
    "auto".to_owned()
}
fn default_group_by_uploader() -> bool {
    true
}
fn default_batch_name() -> String {
    "url_batch".to_owned()
}

#[derive(Debug, Deserialize)]
pub struct CreateManualDownloadRequest {
    #[serde(default = "default_source_mode")]
    pub source_mode: String,
    #[serde(default = "default_site")]
    pub site: String,
    #[serde(default)]
    pub usernames: Vec<String>,
    #[serde(default = "default_target_type")]
    pub target_type: String,
    #[serde(default)]
    pub urls: Vec<String>,
    #[serde(default = "default_group_by_uploader")]
    pub group_by_uploader: bool,
    #[serde(default = "default_batch_name")]
    pub batch_name: String,
    #[serde(default)]
    pub quality: Option<String>,
    #[serde(default)]
    pub pages: String,
    #[serde(default)]
    pub videos: String,
    #[serde(default)]
    pub keywords: String,
    #[serde(default)]
    pub exclude_keywords: String,
    #[serde(default)]
    pub redownload: bool,
    #[serde(default)]
    pub shorts_only: bool,
    #[serde(default)]
    pub auto_upload: Option<bool>,
    #[serde(default)]
    pub export_only: bool,
    #[serde(default)]
    pub add_to_auto_track: bool,
    #[serde(default)]
    pub subscribe_creator: bool,
}

#[derive(Debug, Default, Deserialize)]
pub struct BatchDeleteJobsRequest {
    #[serde(default)]
    pub job_ids: Vec<i64>,
}

fn is_active_item_status(status: &str) -> bool {
    ACTIVE_ITEM_STATUSES.contains(&status)
}

fn public_job(
    events: &EventBus,
    job: &Map<String, Value>,
    include_export: bool,
) -> Map<String, Value> {
    let mut summary = events.job_summary(job);
    if include_export {
        summary.insert(
            "export_text".to_owned(),
            job.get("export_text")
                .cloned()
                .unwrap_or_else(|| Value::String(String::new())),
        );
    }
    summary
}

fn public_job_items_with_live(
    items: Vec<Map<String, Value>>,
    live: &HashMap<i64, Map<String, Value>>,
) -> Vec<Value> {
    let mut result = Vec::with_capacity(items.len());
    for mut item in items {
        let status = item
            .get("status")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_owned();
        let item_id = item.get("id").and_then(Value::as_i64).unwrap_or(0);
        let progress = if is_active_item_status(&status) {
            live.get(&item_id).cloned()
        } else {
            None
        };
        if let Some(progress) = progress {
            let phase = match progress
                .get("phase")
                .and_then(Value::as_str)
                .filter(|phase| !phase.is_empty())
            {
                Some(phase) => phase.to_owned(),
                None => {
                    if status == "remuxing" {
                        "remuxing".to_owned()
                    } else {
                        "downloading".to_owned()
                    }
                }
            };
            item.insert("progress_phase".to_owned(), Value::String(phase.clone()));
            item.insert(
                "speed_bps".to_owned(),
                progress
                    .get("speed_bps")
                    .cloned()
                    .unwrap_or_else(|| json!(0.0)),
            );
            if matches!(phase.as_str(), "uploading" | "verifying" | "queued") {
                item.insert(
                    "upload_bytes".to_owned(),
                    progress
                        .get("bytes_downloaded")
                        .cloned()
                        .unwrap_or_else(|| json!(0)),
                );
                let bytes_total = progress
                    .get("bytes_total")
                    .and_then(Value::as_i64)
                    .unwrap_or(0);
                if bytes_total > 0
                    && let Some(value) = progress.get("bytes_total").cloned()
                {
                    item.insert("bytes_total".to_owned(), value);
                }
            } else {
                item.insert(
                    "bytes_downloaded".to_owned(),
                    progress
                        .get("bytes_downloaded")
                        .cloned()
                        .unwrap_or_else(|| json!(0)),
                );
                item.insert(
                    "bytes_total".to_owned(),
                    progress
                        .get("bytes_total")
                        .cloned()
                        .unwrap_or_else(|| json!(0)),
                );
            }
        } else {
            item.insert("speed_bps".to_owned(), json!(0.0));
        }
        result.push(Value::Object(public_job_item(&item)));
    }
    result
}

fn job_live_progress_map(
    live: &HashMap<i64, Map<String, Value>>,
    job_id: i64,
    items: &[Map<String, Value>],
) -> Value {
    let inactive_ids: HashSet<i64> = items
        .iter()
        .filter(|item| {
            let status = item.get("status").and_then(Value::as_str).unwrap_or("");
            !is_active_item_status(status)
        })
        .filter_map(|item| item.get("id").and_then(Value::as_i64))
        .collect();
    let mut result = Map::new();
    for (item_id, progress) in live {
        let belongs = progress.get("job_id").and_then(Value::as_i64).unwrap_or(0) == job_id;
        if belongs && !inactive_ids.contains(item_id) {
            result.insert(item_id.to_string(), Value::Object(progress.clone()));
        }
    }
    Value::Object(result)
}

fn value_i64_vec(value: Option<&Value>) -> Vec<i64> {
    value
        .and_then(Value::as_array)
        .map(|items| items.iter().filter_map(Value::as_i64).collect::<Vec<i64>>())
        .unwrap_or_default()
}

pub async fn list_jobs(
    State(state): State<AppState>,
    RawQuery(raw_query): RawQuery,
) -> AppResult<Json<Value>> {
    let params = parse_query(raw_query.as_deref());
    let limit = match query_get(&params, "limit") {
        None => 30,
        Some(raw) => {
            let value =
                parse_i64_param(raw).ok_or_else(|| query_validation_error("limit 必须是整数"))?;
            if !(1..=200).contains(&value) {
                return Err(query_validation_error("limit 必须介于 1 和 200 之间"));
            }
            value
        }
    };
    let jobs = state.repo.list_jobs(limit).await?;
    let items: Vec<Value> = jobs
        .iter()
        .map(|job| Value::Object(state.events.job_summary(job)))
        .collect();
    Ok(Json(json!({"items": items})))
}

pub async fn get_job_detail(
    State(state): State<AppState>,
    Path(job_id): Path<i64>,
    RawQuery(raw_query): RawQuery,
) -> AppResult<Json<Value>> {
    let params = parse_query(raw_query.as_deref());
    let page = match query_get(&params, "page") {
        None => None,
        Some(raw) => {
            let value =
                parse_i64_param(raw).ok_or_else(|| query_validation_error("page 必须是整数"))?;
            if value < 1 {
                return Err(query_validation_error("page 必须大于等于 1"));
            }
            Some(value)
        }
    };
    let page_size = match query_get(&params, "page_size") {
        None => None,
        Some(raw) => {
            let value = parse_i64_param(raw)
                .ok_or_else(|| query_validation_error("page_size 必须是整数"))?;
            if !(1..=200).contains(&value) {
                return Err(query_validation_error("page_size 必须介于 1 和 200 之间"));
            }
            Some(value)
        }
    };
    let status_filter = query_get(&params, "status").unwrap_or("").trim().to_owned();
    let include_export = match query_get(&params, "include_export") {
        None => false,
        Some(raw) => parse_bool_param(raw)
            .ok_or_else(|| query_validation_error("include_export 必须是布尔值"))?,
    };

    let mut use_pagination = page.is_some()
        || page_size.is_some()
        || (!status_filter.is_empty() && status_filter != "all");
    let mut unpaged_job: Option<Map<String, Value>> = None;
    let mut unpaged_items: Vec<Map<String, Value>> = Vec::new();
    if !use_pagination {
        let (exceeds, job, items) = state
            .repo
            .get_job_detail_bounded(job_id, JOB_PAGINATION_THRESHOLD)
            .await?;
        if exceeds {
            use_pagination = true;
        } else {
            unpaged_job = job;
            unpaged_items = items;
        }
    }

    if use_pagination {
        let detail = state
            .repo
            .get_job_detail_page(
                job_id,
                page.unwrap_or(1),
                page_size.unwrap_or(50),
                &status_filter,
            )
            .await?;
        let Some(detail) = detail else {
            return Err(AppError::NotFound("任务不存在".to_owned()));
        };
        let job = detail
            .get("job")
            .and_then(Value::as_object)
            .cloned()
            .unwrap_or_default();
        let items: Vec<Map<String, Value>> = detail
            .get("items")
            .and_then(Value::as_array)
            .map(|rows| {
                rows.iter()
                    .filter_map(|row| row.as_object().cloned())
                    .collect()
            })
            .unwrap_or_default();
        let live = state.events.live_progress_snapshot();
        let job_live_progress = job_live_progress_map(&live, job_id, &items);
        let public_items = public_job_items_with_live(items, &live);
        return Ok(Json(json!({
            "job": Value::Object(public_job(&state.events, &job, include_export)),
            "items": public_items,
            "total": detail.get("total").cloned().unwrap_or(json!(0)),
            "total_all": detail.get("total_all").cloned().unwrap_or(json!(0)),
            "page": detail.get("page").cloned().unwrap_or(json!(1)),
            "page_size": detail.get("page_size").cloned().unwrap_or(json!(0)),
            "status": detail.get("status").cloned().unwrap_or(json!("all")),
            "status_counts": detail.get("status_counts").cloned().unwrap_or(json!({})),
            "paginated": true,
            "live_progress": job_live_progress,
        })));
    }

    let Some(job) = unpaged_job else {
        return Err(AppError::NotFound("任务不存在".to_owned()));
    };
    let live = state.events.live_progress_snapshot();
    let job_live_progress = job_live_progress_map(&live, job_id, &unpaged_items);
    let mut status_counts = Map::new();
    for item in &unpaged_items {
        let status = item
            .get("status")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim()
            .to_owned();
        if status.is_empty() {
            continue;
        }
        let count = status_counts
            .get(&status)
            .and_then(Value::as_i64)
            .unwrap_or(0);
        status_counts.insert(status, Value::from(count + 1));
    }
    let public_items = public_job_items_with_live(unpaged_items, &live);
    let total = public_items.len() as i64;
    Ok(Json(json!({
        "job": Value::Object(public_job(&state.events, &job, include_export)),
        "items": public_items,
        "total": total,
        "total_all": total,
        "page": 1,
        "page_size": total,
        "status": "all",
        "status_counts": Value::Object(status_counts),
        "paginated": false,
        "live_progress": job_live_progress,
    })))
}

pub async fn delete_job(
    State(state): State<AppState>,
    Path(job_id): Path<i64>,
) -> AppResult<Json<Value>> {
    if state.runtime.current_job_id() == Some(job_id) {
        return Err(AppError::Conflict(
            "运行中的任务无法删除，请先停止".to_owned(),
        ));
    }
    let (ok, reason) = state.repo.delete_job(job_id).await?;
    if !ok {
        if reason == "active" {
            return Err(AppError::Conflict(
                "排队或运行中的任务无法删除，请先停止".to_owned(),
            ));
        }
        return Err(AppError::NotFound("任务不存在".to_owned()));
    }
    state
        .events
        .broadcast("jobs_deleted", json!({"job_ids": [job_id]}));
    state.events.broadcast("overview_changed", json!({}));
    Ok(Json(json!({"deleted": true, "id": job_id})))
}

pub async fn batch_delete_jobs(
    State(state): State<AppState>,
    Json(payload): Json<BatchDeleteJobsRequest>,
) -> AppResult<Json<Value>> {
    if payload.job_ids.is_empty() {
        return Err(AppError::BadRequest("请至少选择一个任务".to_owned()));
    }
    let active_id = state.runtime.current_job_id();
    let requested: Vec<i64> = payload
        .job_ids
        .iter()
        .copied()
        .filter(|job_id| Some(*job_id) != active_id)
        .collect();
    let result = state.repo.delete_jobs(&requested).await?;
    let deleted_ids = value_i64_vec(result.get("deleted_ids"));
    let mut skipped = value_i64_vec(result.get("skipped_active_ids"));
    if let Some(active_id) = active_id
        && payload.job_ids.contains(&active_id)
        && !skipped.contains(&active_id)
    {
        skipped.push(active_id);
    }
    if !deleted_ids.is_empty() {
        state
            .events
            .broadcast("jobs_deleted", json!({"job_ids": deleted_ids}));
        state.events.broadcast("overview_changed", json!({}));
    }
    Ok(Json(json!({
        "deleted_count": deleted_ids.len(),
        "deleted_ids": deleted_ids,
        "skipped_active_ids": skipped,
    })))
}

pub async fn get_temp_files(State(state): State<AppState>) -> AppResult<Json<Value>> {
    let tasks = state.tasks.clone();
    let entries = tokio::task::spawn_blocking(move || tasks.list_temp_files())
        .await
        .unwrap_or_default();
    let items: Vec<Value> = entries.into_iter().map(|e| e.to_json()).collect();
    Ok(Json(json!({"items": items})))
}

pub async fn resume_temp_files(State(state): State<AppState>) -> AppResult<Json<Value>> {
    let tasks = state.tasks.clone();
    let temp_files = tokio::task::spawn_blocking(move || tasks.list_temp_files())
        .await
        .unwrap_or_default();
    if temp_files.is_empty() {
        return Err(AppError::BadRequest("当前没有可续传的临时文件".to_owned()));
    }
    let settings = state.repo.get_settings().await?;
    let mut folders: Vec<String> = Vec::new();
    for tf in &temp_files {
        if !tf.folder.is_empty() && !folders.contains(&tf.folder) {
            folders.push(tf.folder.clone());
        }
    }
    let label = if !folders.is_empty() {
        let mut folder_text = folders
            .iter()
            .take(2)
            .cloned()
            .collect::<Vec<_>>()
            .join(", ");
        if folders.len() > 2 {
            folder_text.push_str(&format!(" 等 {} 个目录", folders.len()));
        }
        format!("仅续传临时文件: {folder_text} ({} 个)", temp_files.len())
    } else {
        format!("仅续传临时文件 ({} 个)", temp_files.len())
    };
    let mut params = Map::new();
    params.insert(
        "auto_upload".to_owned(),
        Value::Bool(settings.uploader_enabled),
    );
    let job = state
        .enqueue_job("resume_temp", &label, params, "manual")
        .await?;
    Ok(Json(json!({"job": job})))
}

pub async fn clear_temp_files(State(state): State<AppState>) -> AppResult<Json<Value>> {
    let removed = state
        .tasks
        .clear_idle_temp_files()
        .await
        .map_err(|err| AppError::Conflict(err.to_string()))?;
    state.events.broadcast("overview_changed", json!({}));
    Ok(Json(json!({"removed": removed})))
}

pub async fn create_download_job(
    State(state): State<AppState>,
    Json(payload): Json<CreateManualDownloadRequest>,
) -> AppResult<Json<Value>> {
    if payload.source_mode != "target" && payload.source_mode != "urls" {
        return Err(AppError::UnprocessableEntity(
            "source_mode 必须是 target 或 urls".to_owned(),
        ));
    }
    let settings = state.repo.get_settings().await?;
    let auto_upload = payload.auto_upload.unwrap_or(settings.uploader_enabled);

    if payload.source_mode == "target" {
        let norm_site = normalize_site(&payload.site);
        let mut utype = payload.target_type.trim().to_lowercase();
        if utype.is_empty() {
            utype = "auto".to_owned();
        }
        if norm_site == "xhamster" && utype == "user" {
            utype = "users".to_owned();
        }
        let valid_types: &[&str] = if norm_site == "xhamster" {
            &[
                "auto",
                "creator",
                "pornstar",
                "users",
                "channel",
                "favorites",
            ]
        } else {
            &["auto", "model", "pornstar", "favorites", "liked"]
        };
        if !valid_types.contains(&utype.as_str()) {
            return Err(AppError::BadRequest("不支持的目标类型".to_owned()));
        }
        parse_page_specs(Some(&payload.pages)).map_err(AppError::BadRequest)?;
        parse_page_video_specs(Some(&payload.videos)).map_err(AppError::BadRequest)?;
        if !payload.pages.trim().is_empty() && !payload.videos.trim().is_empty() {
            return Err(AppError::BadRequest(
                "页码范围和指定视频不能同时使用".to_owned(),
            ));
        }
        let is_self_collection =
            utype == "liked" || (norm_site == "xhamster" && utype == "favorites");
        let mut clean_users: Vec<String> = payload
            .usernames
            .iter()
            .map(|u| u.trim().to_owned())
            .filter(|u| !u.is_empty())
            .collect();
        if !is_self_collection {
            for u in &clean_users {
                if INVALID_USERNAME_RE.is_match(u) {
                    return Err(AppError::BadRequest(format!(
                        "用户名格式无效 '{u}'：请输入博主用户名，不要粘贴视频或频道链接"
                    )));
                }
            }
            if clean_users.is_empty() {
                if utype == "favorites" && !settings.ph_logged_in_username.trim().is_empty() {
                    clean_users.push(settings.ph_logged_in_username.trim().to_owned());
                } else {
                    return Err(AppError::BadRequest("请至少输入一个用户名".to_owned()));
                }
            }
        }

        let label_target = if utype == "liked" {
            "Liked Videos".to_owned()
        } else if norm_site == "xhamster" && utype == "favorites" {
            "xHamster Favorites".to_owned()
        } else {
            let mut text = clean_users
                .iter()
                .take(3)
                .cloned()
                .collect::<Vec<_>>()
                .join(", ");
            if clean_users.len() > 3 {
                text.push_str(&format!(" 等 {} 人", clean_users.len()));
            }
            text
        };
        let site_prefix = if norm_site == "xhamster" {
            "[xHamster] "
        } else {
            ""
        };
        let shorts_only = norm_site == "xhamster" && utype != "favorites" && payload.shorts_only;
        let shorts_suffix = if shorts_only { " (Shorts)" } else { "" };
        let prefix = if payload.export_only {
            "导出页面链接"
        } else {
            "下载目标"
        };
        let label = format!("{site_prefix}{prefix}: {label_target}{shorts_suffix}");
        let is_collection = utype == "liked" || utype == "favorites";

        let mut params = Map::new();
        params.insert("site".to_owned(), Value::String(norm_site));
        params.insert(
            "usernames".to_owned(),
            Value::Array(clean_users.into_iter().map(Value::String).collect()),
        );
        params.insert("target_type".to_owned(), Value::String(utype));
        params.insert(
            "quality".to_owned(),
            payload.quality.map(Value::String).unwrap_or(Value::Null),
        );
        params.insert("pages".to_owned(), Value::String(payload.pages));
        params.insert("videos".to_owned(), Value::String(payload.videos));
        params.insert("keywords".to_owned(), Value::String(payload.keywords));
        params.insert(
            "exclude_keywords".to_owned(),
            Value::String(payload.exclude_keywords),
        );
        params.insert("redownload".to_owned(), Value::Bool(payload.redownload));
        params.insert("shorts_only".to_owned(), Value::Bool(shorts_only));
        params.insert("auto_upload".to_owned(), Value::Bool(auto_upload));
        params.insert("export_only".to_owned(), Value::Bool(payload.export_only));
        params.insert(
            "add_to_auto_track".to_owned(),
            Value::Bool(!is_collection && payload.add_to_auto_track),
        );
        params.insert(
            "subscribe_creator".to_owned(),
            Value::Bool(!is_collection && payload.subscribe_creator),
        );
        let job = state
            .enqueue_job("manual_target", &label, params, "manual")
            .await?;
        return Ok(Json(json!({"job": job})));
    }

    let (video_urls, skipped_non_video) = collect_video_urls(&payload.urls);
    if video_urls.is_empty() {
        let detail = if skipped_non_video > 0 {
            "未识别到支持的视频链接"
        } else {
            "请至少提供一条视频链接"
        };
        return Err(AppError::BadRequest(detail.to_owned()));
    }
    let prefix = if payload.export_only {
        "导出页面链接"
    } else {
        "链接下载"
    };
    let label = format!("{prefix}: {} 条链接", video_urls.len());
    let mut params = Map::new();
    params.insert(
        "urls".to_owned(),
        Value::Array(video_urls.into_iter().map(Value::String).collect()),
    );
    params.insert(
        "skipped_non_video".to_owned(),
        Value::from(skipped_non_video as i64),
    );
    params.insert(
        "group_by_uploader".to_owned(),
        Value::Bool(payload.group_by_uploader),
    );
    params.insert("batch_name".to_owned(), Value::String(payload.batch_name));
    params.insert(
        "quality".to_owned(),
        payload.quality.map(Value::String).unwrap_or(Value::Null),
    );
    params.insert("keywords".to_owned(), Value::String(payload.keywords));
    params.insert(
        "exclude_keywords".to_owned(),
        Value::String(payload.exclude_keywords),
    );
    params.insert("redownload".to_owned(), Value::Bool(payload.redownload));
    params.insert("auto_upload".to_owned(), Value::Bool(auto_upload));
    params.insert("export_only".to_owned(), Value::Bool(payload.export_only));
    params.insert(
        "add_to_auto_track".to_owned(),
        Value::Bool(payload.add_to_auto_track),
    );
    params.insert(
        "subscribe_creator".to_owned(),
        Value::Bool(payload.subscribe_creator),
    );
    let job = state
        .enqueue_job("manual_urls", &label, params, "manual")
        .await?;
    Ok(Json(json!({"job": job})))
}

pub async fn cancel_job(
    State(state): State<AppState>,
    Path(job_id): Path<i64>,
) -> AppResult<Json<Value>> {
    let ok = state.tasks.cancel_job(job_id).await?;
    if !ok {
        return Err(AppError::BadRequest("任务不存在或已结束".to_owned()));
    }
    Ok(Json(json!({"cancelled": true})))
}

pub async fn retry_failed_items(
    State(state): State<AppState>,
    Path(job_id): Path<i64>,
) -> AppResult<Json<Value>> {
    let job = state.tasks.resume_job_in_place(job_id).await?;
    Ok(Json(json!({"job": Value::Object(job)})))
}
