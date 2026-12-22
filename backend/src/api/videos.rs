//! Video history list, filtered facets/stats, and verified deletion endpoints.

use std::collections::{HashMap, HashSet};
use std::path::PathBuf;

use axum::Json;
use axum::body::Bytes;
use axum::extract::{Path, RawQuery, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use serde::Deserialize;
use serde_json::{Map, Value, json};

use crate::db::pool::query_all;
use crate::db::repo::videos::video_cleanup_blocked_in;
use crate::db::repo::{VideoQuery, normalize_site, video_page_for_total};
use crate::error::{AppError, AppResult};
use crate::parsers::pornhub::video::safe_video_page_url;
use crate::services::file_ops::{FileSnapshot, delete_verified_source, file_snapshot};
use crate::services::playback::NO_CACHE;
use crate::state::AppState;

use super::{parse_bool_param, parse_i64_param, parse_query, query_get, query_validation_error};

#[derive(Debug, Default, Deserialize)]
pub struct BatchDeleteVideosRequest {
    #[serde(default)]
    pub viewkeys: Vec<String>,
    #[serde(default)]
    pub delete_local_files: bool,
}

#[derive(Debug, Default, Deserialize)]
pub struct EnrichMetadataRequest {
    #[serde(default)]
    pub site: String,
}

fn parse_page_param(params: &[(String, String)]) -> AppResult<i64> {
    match query_get(params, "page") {
        None => Ok(1),
        Some(raw) => {
            let value =
                parse_i64_param(raw).ok_or_else(|| query_validation_error("page 必须是整数"))?;
            if value < 1 {
                return Err(query_validation_error("page 必须大于等于 1"));
            }
            Ok(value)
        }
    }
}

fn parse_page_size_param(params: &[(String, String)]) -> AppResult<i64> {
    match query_get(params, "page_size") {
        None => Ok(30),
        Some(raw) => {
            let value = parse_i64_param(raw)
                .ok_or_else(|| query_validation_error("page_size 必须是整数"))?;
            if !(1..=100).contains(&value) {
                return Err(query_validation_error("page_size 必须介于 1 和 100 之间"));
            }
            Ok(value)
        }
    }
}

pub async fn list_videos(
    State(state): State<AppState>,
    RawQuery(raw_query): RawQuery,
) -> AppResult<Json<Value>> {
    let params = parse_query(raw_query.as_deref());
    let site = query_get(&params, "site").unwrap_or("").to_owned();
    let search = query_get(&params, "search").unwrap_or("").to_owned();
    let uploader = query_get(&params, "uploader").unwrap_or("").to_owned();
    let status = query_get(&params, "status").unwrap_or("").to_owned();
    let quality = query_get(&params, "quality").unwrap_or("").to_owned();
    let time_range = query_get(&params, "time_range").unwrap_or("").to_owned();
    let sort_by = query_get(&params, "sort_by")
        .unwrap_or("activity")
        .to_owned();
    let page = parse_page_param(&params)?;
    let page_size = parse_page_size_param(&params)?;
    let include_meta = match query_get(&params, "include_meta") {
        None => true,
        Some(raw) => parse_bool_param(raw)
            .ok_or_else(|| query_validation_error("include_meta 必须是布尔值"))?,
    };

    let filters = VideoQuery {
        site,
        search,
        uploader,
        status,
        quality,
        time_range,
        sort_by,
        page,
        page_size,
        known_total: None,
        clamp_page: true,
    };

    let history = state.repo.history_page(filters, include_meta).await?;
    Ok(Json(json!({
        "items": history.items,
        "total": history.total,
        "page": video_page_for_total(page, page_size, history.total),
        "page_size": page_size,
        "facets": history.facets,
        "stats": history.stats,
    })))
}

struct DeleteOutcome {
    deleted: Vec<String>,
    removed_files: i64,
    skipped: Vec<String>,
    file_errors: Vec<String>,
}

struct PendingFileDelete {
    viewkey: String,
    path: PathBuf,
    snapshot: FileSnapshot,
}

struct DeletePlan {
    deleted: Vec<String>,
    skipped: Vec<String>,
    pending_files: Vec<PendingFileDelete>,
    root: PathBuf,
}

fn remove_local_files(items: Vec<PendingFileDelete>, root: &std::path::Path) -> (i64, Vec<String>) {
    let mut removed = 0_i64;
    let mut errors = Vec::new();
    for item in items {
        let still_inside = std::fs::canonicalize(&item.path)
            .map(|resolved| resolved.starts_with(root))
            .unwrap_or(false);
        if !still_inside {
            errors.push(format!(
                "文件已不在下载目录内，跳过删除: {}",
                item.path.display()
            ));
            continue;
        }
        let snapshot_matches = file_snapshot(&item.path) == Some(item.snapshot);
        if delete_verified_source(&item.path, Some(item.snapshot)) {
            removed += 1;
            if item.path.parent() != Some(root)
                && let Some(parent) = item.path.parent()
            {
                let _ = std::fs::remove_dir(parent);
            }
        } else if snapshot_matches {
            errors.push(format!("删除本地文件失败: {}", item.path.display()));
        } else {
            errors.push(format!(
                "本地文件已变化或不存在，未删除: {}",
                item.path.display()
            ));
        }
    }
    (removed, errors)
}

fn dedupe_viewkeys(viewkeys: &[String]) -> Vec<String> {
    let mut seen = HashSet::new();
    let mut keys = Vec::new();
    for key in viewkeys {
        let key = key.trim().to_owned();
        if !key.is_empty() && seen.insert(key.clone()) {
            keys.push(key);
        }
    }
    keys
}

async fn delete_video_records(
    state: &AppState,
    viewkeys: &[String],
    delete_local_files: bool,
) -> AppResult<DeleteOutcome> {
    let keys = dedupe_viewkeys(viewkeys);
    if keys.is_empty() {
        return Ok(DeleteOutcome {
            deleted: Vec::new(),
            removed_files: 0,
            skipped: Vec::new(),
            file_errors: Vec::new(),
        });
    }
    let downloads_dir = state.env.downloads_dir();
    let keys_for_closure = keys.clone();
    let plan = state
        .db
        .with_write_tx_opts(
            move |conn| -> anyhow::Result<DeletePlan> {
                let root = std::fs::canonicalize(&downloads_dir).unwrap_or(downloads_dir);
                let blocked = video_cleanup_blocked_in(conn, &keys_for_closure, false)?;
                let allowed: Vec<String> = keys_for_closure
                    .iter()
                    .filter(|key| !blocked.contains(*key))
                    .cloned()
                    .collect();

                let mut candidates: HashMap<String, (PathBuf, FileSnapshot)> = HashMap::new();
                if delete_local_files && !allowed.is_empty() {
                    for chunk in allowed.chunks(400) {
                        let placeholders = vec!["?"; chunk.len()].join(",");
                        let sql = format!(
                            "SELECT viewkey, local_path FROM videos WHERE viewkey IN ({placeholders})"
                        );
                        let rows = query_all(conn, &sql, chunk.to_vec())?;
                        for row in rows {
                            let viewkey = row
                                .get("viewkey")
                                .and_then(Value::as_str)
                                .unwrap_or("")
                                .to_owned();
                            let local_path = row
                                .get("local_path")
                                .and_then(Value::as_str)
                                .unwrap_or("");
                            if local_path.is_empty() {
                                continue;
                            }
                            let path = PathBuf::from(local_path);
                            let Ok(meta) = std::fs::symlink_metadata(&path) else {
                                continue;
                            };
                            if meta.file_type().is_symlink() {
                                continue;
                            }
                            let Ok(resolved) = std::fs::canonicalize(&path) else {
                                continue;
                            };
                            if resolved == root || !resolved.starts_with(&root) {
                                continue;
                            }
                            if let Some(snapshot) = file_snapshot(&resolved) {
                                candidates.insert(viewkey, (resolved, snapshot));
                            }
                        }
                    }
                }

                let mut deleted_set: HashSet<String> = HashSet::new();
                for chunk in allowed.chunks(400) {
                    let placeholders = vec!["?"; chunk.len()].join(",");
                    let sql = format!(
                        "DELETE FROM videos WHERE viewkey IN ({placeholders}) RETURNING viewkey"
                    );
                    let rows = query_all(conn, &sql, chunk.to_vec())?;
                    for row in rows {
                        let key = row
                            .get("viewkey")
                            .and_then(Value::as_str)
                            .unwrap_or("")
                            .to_owned();
                        if !key.is_empty() {
                            deleted_set.insert(key);
                        }
                    }
                }
                let deleted: Vec<String> = keys_for_closure
                    .iter()
                    .filter(|key| deleted_set.contains(*key))
                    .cloned()
                    .collect();

                let mut pending_files = Vec::new();
                if delete_local_files && !deleted.is_empty() {
                    let blocked_before_unlink =
                        video_cleanup_blocked_in(conn, &deleted, false)?;
                    for key in &deleted {
                        if blocked_before_unlink.contains(key) {
                            continue;
                        }
                        let Some((path, snapshot)) = candidates.get(key) else {
                            continue;
                        };
                        pending_files.push(PendingFileDelete {
                            viewkey: key.clone(),
                            path: path.clone(),
                            snapshot: *snapshot,
                        });
                    }
                }
                let skipped: Vec<String> = keys_for_closure
                    .iter()
                    .filter(|key| blocked.contains(*key))
                    .cloned()
                    .collect();
                Ok(DeletePlan {
                    deleted,
                    skipped,
                    pending_files,
                    root,
                })
            },
            true,
            false,
        )
        .await
        .map_err(AppError::Internal)?;

    let mut outcome = DeleteOutcome {
        deleted: plan.deleted,
        removed_files: 0,
        skipped: plan.skipped,
        file_errors: Vec::new(),
    };
    if !delete_local_files || plan.pending_files.is_empty() {
        return Ok(outcome);
    }
    let pending_keys: Vec<String> = plan
        .pending_files
        .iter()
        .map(|item| item.viewkey.clone())
        .collect();
    // Re-check active usage after the delete has committed. The file cleanup
    // must never run while the transaction is still open.
    let blocked_after_commit = match state.repo.video_cleanup_blocked(&pending_keys, false).await {
        Ok(blocked) => blocked,
        Err(err) => {
            outcome.file_errors.push(format!(
                "无法复查待删除本地文件的占用状态，已跳过磁盘清理: {err}"
            ));
            pending_keys.into_iter().collect()
        }
    };
    let removable: Vec<PendingFileDelete> = plan
        .pending_files
        .into_iter()
        .filter(|item| !blocked_after_commit.contains(&item.viewkey))
        .collect();
    if !removable.is_empty() {
        let root = plan.root;
        match tokio::task::spawn_blocking(move || remove_local_files(removable, &root)).await {
            Ok((removed, errors)) => {
                outcome.removed_files = removed;
                outcome.file_errors.extend(errors);
            }
            Err(err) => {
                outcome
                    .file_errors
                    .push(format!("本地文件清理任务执行失败: {err}"));
            }
        }
    }
    for error in &outcome.file_errors {
        state.events.emit_log(
            "WARNING",
            &format!("历史记录已删除，但本地文件清理未完成: {error}"),
            None,
        );
    }
    Ok(outcome)
}

fn apply_no_cache_headers(response: &mut Response) {
    let headers = response.headers_mut();
    for (name, value) in NO_CACHE {
        let lower = name.to_ascii_lowercase();
        if let Ok(header_name) = axum::http::HeaderName::from_bytes(lower.as_bytes()) {
            headers.insert(header_name, HeaderValue::from_static(value));
        }
    }
}

fn playback_result(result: AppResult<Response>) -> Response {
    match result {
        Ok(mut response) => {
            apply_no_cache_headers(&mut response);
            response
        }
        Err(err) => {
            let mut response = err.into_response();
            apply_no_cache_headers(&mut response);
            response
        }
    }
}

pub async fn resolve_video_playback(
    State(state): State<AppState>,
    Path(viewkey): Path<String>,
) -> Response {
    let result = async {
        let record = state
            .repo
            .get_video(&viewkey)
            .await?
            .ok_or_else(|| AppError::NotFound("视频记录不存在".to_owned()))?;
        let settings = state.repo.get_settings().await?;
        let value = state.playback.resolve(&record, &settings).await?;
        Ok::<Response, AppError>((StatusCode::OK, Json(value)).into_response())
    }
    .await;
    playback_result(result)
}

pub async fn stream_video_playback(
    State(state): State<AppState>,
    Path((viewkey, ticket, index)): Path<(String, String, i64)>,
    headers: HeaderMap,
) -> Response {
    let range = headers
        .get("range")
        .and_then(|value| value.to_str().ok())
        .map(str::to_owned);
    let result = async {
        if index < 0 {
            return Err(AppError::NotFound("没有找到该画质".to_owned()));
        }
        state
            .playback
            .stream(&viewkey, &ticket, index as usize, range.as_deref())
            .await
    }
    .await;
    playback_result(result)
}

pub async fn stream_video_playback_playlist(
    State(state): State<AppState>,
    Path((viewkey, ticket, index)): Path<(String, String, i64)>,
) -> Response {
    let result = async {
        if index < 0 {
            return Err(AppError::NotFound("没有找到该画质".to_owned()));
        }
        state
            .playback
            .playlist(&viewkey, &ticket, index as usize)
            .await
    }
    .await;
    playback_result(result)
}

pub async fn stream_video_playback_segment(
    State(state): State<AppState>,
    Path((viewkey, ticket, index, seg_id)): Path<(String, String, i64, i64)>,
    headers: HeaderMap,
) -> Response {
    let range = headers
        .get("range")
        .and_then(|value| value.to_str().ok())
        .map(str::to_owned);
    let result = async {
        if index < 0 {
            return Err(AppError::NotFound("没有找到该画质".to_owned()));
        }
        if seg_id < 0 {
            return Err(AppError::NotFound("没有找到该播放分片".to_owned()));
        }
        state
            .playback
            .segment(
                &viewkey,
                &ticket,
                index as usize,
                seg_id as usize,
                range.as_deref(),
            )
            .await
    }
    .await;
    playback_result(result)
}

pub async fn delete_video_record(
    State(state): State<AppState>,
    Path(viewkey): Path<String>,
    RawQuery(raw_query): RawQuery,
) -> AppResult<Json<Value>> {
    let params = parse_query(raw_query.as_deref());
    let delete_local_file = match query_get(&params, "delete_local_file") {
        None => false,
        Some(raw) => parse_bool_param(raw)
            .ok_or_else(|| query_validation_error("delete_local_file 必须是布尔值"))?,
    };
    let outcome = delete_video_records(&state, &[viewkey], delete_local_file).await?;
    if !outcome.skipped.is_empty() {
        return Err(AppError::Conflict(
            "视频正在下载或上传，请在任务结束后删除".to_owned(),
        ));
    }
    if outcome.deleted.is_empty() {
        return Err(AppError::NotFound("视频记录不存在".to_owned()));
    }
    state.events.broadcast("history_changed", json!({}));
    state.events.broadcast("overview_changed", json!({}));
    let mut body = json!({
        "deleted": true,
        "deleted_local_file": outcome.removed_files > 0,
    });
    if !outcome.file_errors.is_empty() {
        body["file_errors"] = json!(outcome.file_errors);
    }
    Ok(Json(body))
}

pub async fn batch_delete_video_records(
    State(state): State<AppState>,
    Json(payload): Json<BatchDeleteVideosRequest>,
) -> AppResult<Json<Value>> {
    if payload.viewkeys.is_empty() {
        return Err(AppError::BadRequest("请至少选择一条视频记录".to_owned()));
    }
    let outcome =
        delete_video_records(&state, &payload.viewkeys, payload.delete_local_files).await?;
    if !outcome.deleted.is_empty() {
        state.events.broadcast("history_changed", json!({}));
        state.events.broadcast("overview_changed", json!({}));
    }
    let mut body = json!({
        "deleted_count": outcome.deleted.len(),
        "deleted_viewkeys": outcome.deleted,
        "deleted_files_count": outcome.removed_files,
        "skipped_active_count": outcome.skipped.len(),
        "skipped_viewkeys": outcome.skipped,
    });
    if !outcome.file_errors.is_empty() {
        body["file_errors"] = json!(outcome.file_errors);
    }
    Ok(Json(body))
}

pub async fn enrich_baseline_metadata(
    State(state): State<AppState>,
    RawQuery(raw_query): RawQuery,
    body: Bytes,
) -> AppResult<Json<Value>> {
    let query = parse_query(raw_query.as_deref());
    let query_site = query_get(&query, "site").map(str::to_owned);
    let body_site = if body.iter().all(u8::is_ascii_whitespace) {
        String::new()
    } else {
        let parsed: EnrichMetadataRequest = serde_json::from_slice(&body)
            .map_err(|err| AppError::UnprocessableEntity(format!("请求体格式错误: {err}")))?;
        parsed.site
    };
    let raw_site = query_site.unwrap_or(body_site).trim().to_owned();
    let site_filter = if raw_site.is_empty() {
        String::new()
    } else {
        normalize_site(&raw_site)
    };
    let count = state
        .repo
        .count_baseline_metadata_candidates(&site_filter, None)
        .await?;
    if count == 0 {
        return Err(AppError::BadRequest(
            "没有需要补全元数据的基线视频".to_owned(),
        ));
    }
    let mut params = Map::new();
    if !site_filter.is_empty() {
        params.insert("site".to_owned(), Value::String(site_filter));
    }
    let label = format!("补全基线元数据 ({count} 条)");
    let job = state
        .enqueue_job("enrich_metadata", &label, params, "manual")
        .await?;
    Ok(Json(json!({"job": job, "count": count})))
}

pub async fn redownload_video(
    State(state): State<AppState>,
    Path(viewkey): Path<String>,
) -> AppResult<Json<Value>> {
    let vkey = viewkey.trim().to_owned();
    let Some(record) = state.repo.get_video(&vkey).await? else {
        return Err(AppError::NotFound("视频记录不存在".to_owned()));
    };
    let settings = state.repo.get_settings().await?;
    let site = normalize_site(
        record
            .get("site")
            .and_then(Value::as_str)
            .unwrap_or("pornhub"),
    );
    let page_url = safe_video_page_url(
        record.get("video_page_url").and_then(Value::as_str),
        &site,
        &vkey,
    );
    let title = record
        .get("title")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .unwrap_or(&vkey);
    let label = format!("重新下载: {title}");
    let mut params = Map::new();
    params.insert("urls".to_owned(), json!([page_url]));
    params.insert("group_by_uploader".to_owned(), Value::Bool(true));
    params.insert("redownload".to_owned(), Value::Bool(true));
    params.insert(
        "auto_upload".to_owned(),
        Value::Bool(settings.uploader_enabled),
    );
    let job = state
        .enqueue_job("manual_urls", &label, params, "manual")
        .await?;
    Ok(Json(json!({"job": job})))
}
