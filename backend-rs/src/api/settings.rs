//! Runtime settings, avatar, logs, and ServerChan test endpoints.

use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use axum::Json;
use axum::body::Body;
use axum::extract::{RawQuery, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode};
use axum::response::Response;
use base64::Engine as _;
use rand::RngCore;
use serde::Deserialize;
use serde_json::{Map, Value, json};

use crate::config::{REDACTED_PLACEHOLDER, RuntimeSettings};
use crate::error::{AppError, AppResult};
use crate::services::avatar_cache::detect_avatar_image;
use crate::services::captcha::{self, LogCallback, get_yescaptcha_balance_with};
use crate::services::cookie_ops::{
    LoginOptions, check_cookie_valid_with_deps, check_xhamster_cookie_valid_with_deps,
    format_cookie_valid_message, login_and_get_cookies, login_xhamster_and_get_cookies,
    prefer_cased_username,
};
use crate::services::notifier::send_serverchan;
use crate::services::rclone_flags::parse_safe_rclone_extra_flags;
use crate::services::uploader::{list_rclone_remotes, test_rclone_remotes};
use crate::state::AppState;

use super::{parse_bool_param, parse_query, query_get, query_validation_error};

const MAX_AVATAR_BYTES: usize = 2 * 1024 * 1024;
pub(super) const MAX_AVATAR_JSON_BYTES: usize = 4 * MAX_AVATAR_BYTES.div_ceil(3) + 1024;
const ACCOUNT_AVATAR_EXTS: [(&str, &str); 4] = [
    (".png", "image/png"),
    (".jpg", "image/jpeg"),
    (".webp", "image/webp"),
    (".gif", "image/gif"),
];

#[derive(Debug, Deserialize)]
pub struct AvatarUploadRequest {
    pub data_url: String,
}

#[derive(Debug, Deserialize)]
pub struct CookieImportRequest {
    pub cookie: String,
}

fn settings_payload(state: &AppState, settings: &RuntimeSettings) -> Value {
    json!({
        "settings": settings.to_redacted_dict(),
        "cookie_status": state.runtime.cookie_status().to_json(),
        "xh_cookie_status": state.runtime.xh_cookie_status().to_json(),
    })
}

fn map_settings_error(err: anyhow::Error) -> AppError {
    if let Some(message) = err.downcast_ref::<String>() {
        AppError::BadRequest(message.clone())
    } else {
        AppError::Internal(err)
    }
}

pub async fn get_settings(State(state): State<AppState>) -> AppResult<Json<Value>> {
    let settings = state.repo.get_settings().await?;
    Ok(Json(settings_payload(&state, &settings)))
}

pub async fn update_settings(
    State(state): State<AppState>,
    Json(patch): Json<Map<String, Value>>,
) -> AppResult<Json<Value>> {
    if let Some(Value::String(flags)) = patch.get("rclone_extra_flags")
        && flags != REDACTED_PLACEHOLDER
        && let Err(message) = parse_safe_rclone_extra_flags(flags, &[], true)
    {
        return Err(AppError::BadRequest(message));
    }
    let (current, updated) = state
        .repo
        .patch_settings(&patch)
        .await
        .map_err(map_settings_error)?;

    let proxy_changed = updated.proxy_url != current.proxy_url;
    if updated.ph_cookie != current.ph_cookie || proxy_changed {
        state.runtime.reset_cookie_status();
    }
    if updated.xh_cookie != current.xh_cookie || proxy_changed {
        state.runtime.reset_xh_cookie_status();
    }
    if updated.rclone_remote != current.rclone_remote
        || updated.rclone_backup_remotes != current.rclone_backup_remotes
        || updated.rclone_remote_strategy != current.rclone_remote_strategy
    {
        state.clear_remote_cooldowns(None);
    }
    state.events.broadcast("overview_changed", json!({}));
    Ok(Json(settings_payload(&state, &updated)))
}

fn find_avatar_file(data_dir: &Path) -> Option<(PathBuf, &'static str)> {
    for (ext, mime) in ACCOUNT_AVATAR_EXTS {
        let candidate = data_dir.join(format!("account_avatar{ext}"));
        if let Ok(meta) = std::fs::symlink_metadata(&candidate)
            && !meta.file_type().is_symlink()
            && meta.is_file()
        {
            return Some((candidate, mime));
        }
    }
    None
}

fn remove_avatar_files(data_dir: &Path, keep: Option<&Path>) {
    for (ext, _) in ACCOUNT_AVATAR_EXTS {
        let candidate = data_dir.join(format!("account_avatar{ext}"));
        if keep.is_some_and(|keep| keep == candidate) {
            continue;
        }
        let _ = std::fs::remove_file(candidate);
    }
}

fn store_avatar_file(data_dir: &Path, ext: &str, decoded: &[u8]) -> std::io::Result<()> {
    std::fs::create_dir_all(data_dir)?;
    let target_path = data_dir.join(format!("account_avatar{ext}"));
    let mut random = [0_u8; 8];
    rand::thread_rng().fill_bytes(&mut random);
    let draft = data_dir.join(format!(".avatar-{}", hex::encode(random)));
    let result = (|| -> std::io::Result<()> {
        let mut file = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&draft)?;
        file.write_all(decoded)?;
        file.flush()?;
        std::fs::rename(&draft, &target_path)?;
        Ok(())
    })();
    if result.is_err() {
        let _ = std::fs::remove_file(&draft);
        return result;
    }
    remove_avatar_files(data_dir, Some(&target_path));
    Ok(())
}

fn avatar_url_for(version: &str) -> String {
    if version.is_empty() {
        String::new()
    } else {
        format!("/api/settings/avatar?v={version}")
    }
}

pub async fn get_account_avatar(
    State(state): State<AppState>,
    RawQuery(raw_query): RawQuery,
    headers: HeaderMap,
) -> AppResult<Response> {
    let data_dir = state.env.resolved_data_dir();
    let (content, mime) =
        tokio::task::spawn_blocking(move || -> AppResult<(Vec<u8>, &'static str)> {
            let Some((path, mime)) = find_avatar_file(&data_dir) else {
                return Err(AppError::NotFound("未设置自定义头像".to_owned()));
            };
            let mut content = Vec::new();
            let read_result = std::fs::File::open(&path).and_then(|mut file| {
                Read::by_ref(&mut file)
                    .take((MAX_AVATAR_BYTES + 1) as u64)
                    .read_to_end(&mut content)
            });
            if read_result.is_err() {
                return Err(AppError::NotFound("头像文件读取失败".to_owned()));
            }
            if content.len() > MAX_AVATAR_BYTES || detect_avatar_image(&content).is_none() {
                return Err(AppError::NotFound("头像文件无效".to_owned()));
            }
            Ok((content, mime))
        })
        .await
        .map_err(|err| anyhow::anyhow!("avatar read task failed: {err}"))??;
    let settings = state.repo.get_settings().await?;
    let params = parse_query(raw_query.as_deref());
    let req_version = query_get(&params, "v").unwrap_or("").trim();
    let is_versioned = !req_version.is_empty() && req_version == settings.account_avatar_version;
    let cache_control = if is_versioned {
        "private, max-age=31536000, immutable"
    } else {
        "private, max-age=86400"
    };

    let mut response_headers = HeaderMap::new();
    response_headers.insert("cache-control", HeaderValue::from_static(cache_control));
    response_headers.insert(
        "x-content-type-options",
        HeaderValue::from_static("nosniff"),
    );
    if !settings.account_avatar_version.is_empty() {
        let etag = format!("\"{}\"", settings.account_avatar_version);
        response_headers.insert(
            "etag",
            HeaderValue::from_str(&etag)
                .map_err(|err| anyhow::anyhow!("invalid etag header: {err}"))?,
        );
        let if_none_match = headers
            .get("if-none-match")
            .and_then(|value| value.to_str().ok())
            .map(str::trim)
            .unwrap_or("");
        if if_none_match == etag {
            let mut response = Response::new(Body::empty());
            *response.status_mut() = StatusCode::NOT_MODIFIED;
            *response.headers_mut() = response_headers;
            return Ok(response);
        }
    }
    response_headers.insert(
        "content-type",
        HeaderValue::from_str(mime)
            .map_err(|err| anyhow::anyhow!("invalid content type header: {err}"))?,
    );
    let mut response = Response::new(Body::from(content));
    *response.status_mut() = StatusCode::OK;
    *response.headers_mut() = response_headers;
    Ok(response)
}

pub async fn upload_account_avatar(
    State(state): State<AppState>,
    Json(payload): Json<AvatarUploadRequest>,
) -> AppResult<Json<Value>> {
    let raw_str = payload.data_url.trim();
    if raw_str.is_empty() {
        return Err(AppError::BadRequest("请选择要上传的图片".to_owned()));
    }
    let b64_part = if raw_str.starts_with("data:") {
        match raw_str.split_once(',') {
            Some((_, encoded)) => encoded,
            None => raw_str,
        }
    } else {
        raw_str
    };
    if b64_part.chars().count() > 4 * MAX_AVATAR_BYTES.div_ceil(3) {
        return Err(AppError::BadRequest(
            "头像图片过大（请控制在 2 MB 以内）".to_owned(),
        ));
    }
    let decoded = base64::engine::general_purpose::STANDARD
        .decode(b64_part)
        .map_err(|_| AppError::BadRequest("图片编码无效，请重新选择图片".to_owned()))?;
    if decoded.is_empty() || decoded.len() > MAX_AVATAR_BYTES {
        return Err(AppError::BadRequest(
            "头像图片过大（请控制在 2 MB 以内）".to_owned(),
        ));
    }
    let Some((ext, _)) = detect_avatar_image(&decoded) else {
        return Err(AppError::BadRequest(
            "仅支持 PNG、JPG、WebP 或 GIF 图片格式".to_owned(),
        ));
    };
    let env = state.env.clone();
    let data_dir = env.resolved_data_dir();
    tokio::task::spawn_blocking(move || -> std::io::Result<()> {
        env.ensure_dirs()?;
        store_avatar_file(&data_dir, ext, &decoded)
    })
    .await
    .map_err(|err| anyhow::anyhow!("avatar store task failed: {err}"))?
    .map_err(|err| anyhow::anyhow!("failed to store avatar: {err}"))?;

    let mut random = [0_u8; 6];
    rand::thread_rng().fill_bytes(&mut random);
    let version = hex::encode(random);
    let mut patch = Map::new();
    patch.insert("account_avatar_version".to_owned(), Value::String(version));
    let updated = state
        .repo
        .update_settings_patch(&patch)
        .await
        .map_err(map_settings_error)?;
    state.events.broadcast("overview_changed", json!({}));
    Ok(Json(json!({
        "avatar_url": avatar_url_for(&updated.account_avatar_version),
        "account_avatar_version": updated.account_avatar_version,
        "settings": updated.to_redacted_dict(),
    })))
}

pub async fn delete_account_avatar(State(state): State<AppState>) -> AppResult<Json<Value>> {
    let data_dir = state.env.resolved_data_dir();
    let _ = tokio::task::spawn_blocking(move || remove_avatar_files(&data_dir, None)).await;
    let mut patch = Map::new();
    patch.insert(
        "account_avatar_version".to_owned(),
        Value::String(String::new()),
    );
    let updated = state
        .repo
        .update_settings_patch(&patch)
        .await
        .map_err(map_settings_error)?;
    state.events.broadcast("overview_changed", json!({}));
    Ok(Json(json!({
        "avatar_url": "",
        "account_avatar_version": updated.account_avatar_version,
        "settings": updated.to_redacted_dict(),
    })))
}

pub async fn get_recent_logs(State(state): State<AppState>) -> Json<Value> {
    Json(json!({"items": state.events.recent_logs(300)}))
}

pub async fn clear_logs(State(state): State<AppState>) -> Json<Value> {
    let watermark = state.events.clear_logs();
    state
        .events
        .broadcast("logs_cleared", Value::Object(watermark.clone()));
    let mut body = Map::new();
    body.insert("cleared".to_owned(), Value::Bool(true));
    for (key, value) in watermark {
        body.insert(key, value);
    }
    Json(Value::Object(body))
}

pub async fn test_notify(State(state): State<AppState>) -> AppResult<Json<Value>> {
    let settings = state.repo.get_settings().await?;
    let (ok, message) = send_serverchan(
        "PH-DL 通知测试",
        "这是一条来自 PH-DL Web 控制面板的测试通知。",
        &settings,
        true,
    )
    .await;
    Ok(Json(json!({"ok": ok, "message": message})))
}

async fn check_saved_cookie(
    state: &AppState,
    prefix: &str,
    settings: &RuntimeSettings,
    imported: bool,
) -> AppResult<Value> {
    let deps = state.cookie_ops_deps();
    let proxy = settings.normalized_proxy();
    let (valid, message, username, site_label) = if prefix == "xh" {
        let (valid, message, username) = check_xhamster_cookie_valid_with_deps(
            &settings.xh_cookie,
            proxy.as_deref(),
            settings.request_timeout,
            &deps,
        )
        .await;
        (valid, message, username, "xHamster")
    } else {
        let result = check_cookie_valid_with_deps(
            &settings.ph_cookie,
            proxy.as_deref(),
            settings.request_timeout,
            &deps,
        )
        .await;
        (
            result.valid,
            result.message,
            result.logged_in_username,
            "PornHub",
        )
    };
    let existing_username = if prefix == "xh" {
        &settings.xh_logged_in_username
    } else {
        &settings.ph_logged_in_username
    };
    let resolved_user = if valid {
        prefer_cased_username(&username, existing_username)
    } else {
        String::new()
    };
    if state
        .repo
        .save_cookie_check(prefix, settings, &resolved_user)
        .await?
        .is_none()
    {
        return Ok(json!({
            "valid": false,
            "message": "检测结果已被更新的 Cookie 或代理设置替代，请重新检测。",
            "logged_in_username": "",
            "superseded": true,
        }));
    }
    let raw_message = if valid {
        format_cookie_valid_message(&resolved_user)
    } else {
        message
    };
    let status_msg = state.repo.redact_diagnostic(&raw_message);
    if prefix == "xh" {
        state
            .runtime
            .set_xh_cookie_status(Some(valid), status_msg.clone());
    } else {
        state
            .runtime
            .set_cookie_status(Some(valid), status_msg.clone());
    }
    state.events.broadcast("overview_changed", json!({}));
    let level = if valid { "INFO" } else { "WARNING" };
    let action = if imported {
        "已导入并测活"
    } else {
        "有效性检测"
    };
    state.events.emit_log(
        level,
        &format!("[{site_label} Cookie] {action}: {status_msg}"),
        None,
    );
    Ok(json!({
        "valid": valid,
        "message": status_msg,
        "logged_in_username": resolved_user,
    }))
}

pub async fn test_cookie(State(state): State<AppState>) -> AppResult<Json<Value>> {
    let settings = state.repo.get_settings().await?;
    Ok(Json(
        check_saved_cookie(&state, "ph", &settings, false).await?,
    ))
}

pub async fn import_cookie(
    State(state): State<AppState>,
    Json(payload): Json<CookieImportRequest>,
) -> AppResult<Json<Value>> {
    let raw = payload.cookie.trim();
    if raw.is_empty() {
        return Err(AppError::BadRequest("Cookie 内容不能为空".to_owned()));
    }
    let mut patch = Map::new();
    patch.insert("ph_cookie".to_owned(), Value::String(raw.to_owned()));
    let (current, settings) = state
        .repo
        .patch_settings(&patch)
        .await
        .map_err(map_settings_error)?;
    if current.ph_cookie != settings.ph_cookie {
        state.runtime.reset_cookie_status();
    }
    let checked = check_saved_cookie(&state, "ph", &settings, true).await?;
    let mut body = Map::new();
    body.insert("saved".to_owned(), Value::Bool(true));
    if let Value::Object(object) = checked {
        for (key, value) in object {
            body.insert(key, value);
        }
    }
    Ok(Json(Value::Object(body)))
}

async fn cookie_refresh_failure(
    state: &AppState,
    prefix: &str,
    original: &RuntimeSettings,
    message: &str,
) -> Value {
    let current = match state.repo.save_cookie_check(prefix, original, "").await {
        Ok(current) => current,
        Err(_) => {
            return json!({"success": false, "message": "登录期间连接配置已变更，请重试"});
        }
    };
    let Some(current) = current else {
        return json!({"success": false, "message": "登录期间连接配置已变更，请重试"});
    };
    let mismatch = if prefix == "xh" {
        current.xh_username != original.xh_username || current.xh_password != original.xh_password
    } else {
        current.ph_username != original.ph_username || current.ph_password != original.ph_password
    };
    if mismatch {
        return json!({"success": false, "message": "登录期间连接配置已变更，请重试"});
    }
    let redacted = state.repo.redact_diagnostic(message);
    if prefix == "xh" {
        state
            .runtime
            .set_xh_cookie_status(Some(false), redacted.clone());
    } else {
        state
            .runtime
            .set_cookie_status(Some(false), redacted.clone());
    }
    state.events.broadcast("overview_changed", json!({}));
    json!({
        "success": false,
        "message": redacted,
    })
}

fn events_log_callback(state: &AppState) -> LogCallback {
    let events = state.events.clone();
    Arc::new(move |level, message| {
        events.emit_log(level, message, None);
    })
}

async fn perform_ph_cookie_refresh(state: AppState) -> Value {
    let settings = match state.repo.get_settings().await {
        Ok(settings) => settings,
        Err(err) => {
            return json!({
                "success": false,
                "message": state.repo.redact_diagnostic(&format!("自动登录异常 ({err})")),
            });
        }
    };
    let options = LoginOptions {
        proxy_url: settings.normalized_proxy(),
        timeout: settings.request_timeout,
        yescaptcha_enabled: settings.yescaptcha_enabled,
        yescaptcha_client_key: settings.yescaptcha_client_key.clone(),
        yescaptcha_api_base: captcha::DEFAULT_API_BASE.to_owned(),
        yescaptcha_task_type: settings.yescaptcha_ph_task_type.clone(),
        yescaptcha_timeout_seconds: settings.yescaptcha_timeout_seconds,
        on_log: Some(events_log_callback(&state)),
        cancel: None,
        on_success: None,
        deps: state.cookie_ops_deps(),
    };
    let result = login_and_get_cookies(&settings.ph_username, &settings.ph_password, options).await;
    if !result.success {
        return cookie_refresh_failure(&state, "ph", &settings, &result.message).await;
    }
    let resolved_user =
        prefer_cased_username(&result.logged_in_username, &settings.ph_logged_in_username);
    match state
        .repo
        .save_refreshed_cookie("ph", &settings, &result.cookie_str, &resolved_user)
        .await
    {
        Ok(Some(_)) => {}
        Ok(None) | Err(_) => {
            return json!({"success": false, "message": "登录期间连接配置已变更，请重试"});
        }
    }
    state
        .runtime
        .set_cookie_status(Some(true), format_cookie_valid_message(&resolved_user));
    state.events.broadcast("overview_changed", json!({}));
    json!({
        "success": true,
        "logged_in_username": resolved_user,
        "message": state.repo.redact_diagnostic(&result.message),
    })
}

pub async fn refresh_cookie(
    State(state): State<AppState>,
    RawQuery(raw_query): RawQuery,
) -> AppResult<Json<Value>> {
    let params = parse_query(raw_query.as_deref());
    let wait = match query_get(&params, "wait") {
        None => false,
        Some(raw) => {
            parse_bool_param(raw).ok_or_else(|| query_validation_error("wait 必须是布尔值"))?
        }
    };
    let runner_state = state.clone();
    let result = state
        .logins
        .start(
            "pornhub",
            move || {
                let state = runner_state.clone();
                async move { perform_ph_cookie_refresh(state).await }
            },
            wait,
        )
        .await;
    Ok(Json(result))
}

pub async fn cookie_refresh_status(State(state): State<AppState>) -> Json<Value> {
    Json(state.logins.snapshot("pornhub"))
}

pub async fn test_xh_cookie(State(state): State<AppState>) -> AppResult<Json<Value>> {
    let settings = state.repo.get_settings().await?;
    Ok(Json(
        check_saved_cookie(&state, "xh", &settings, false).await?,
    ))
}

pub async fn import_xh_cookie(
    State(state): State<AppState>,
    Json(payload): Json<CookieImportRequest>,
) -> AppResult<Json<Value>> {
    let raw = payload.cookie.trim();
    if raw.is_empty() {
        return Err(AppError::BadRequest(
            "xHamster Cookie 内容不能为空".to_owned(),
        ));
    }
    let mut patch = Map::new();
    patch.insert("xh_cookie".to_owned(), Value::String(raw.to_owned()));
    let (current, settings) = state
        .repo
        .patch_settings(&patch)
        .await
        .map_err(map_settings_error)?;
    if current.xh_cookie != settings.xh_cookie {
        state.runtime.reset_xh_cookie_status();
    }
    let checked = check_saved_cookie(&state, "xh", &settings, true).await?;
    let mut body = Map::new();
    body.insert("saved".to_owned(), Value::Bool(true));
    if let Value::Object(object) = checked {
        for (key, value) in object {
            body.insert(key, value);
        }
    }
    Ok(Json(Value::Object(body)))
}

async fn perform_xh_cookie_refresh(state: AppState) -> Value {
    let settings = match state.repo.get_settings().await {
        Ok(settings) => settings,
        Err(err) => {
            return json!({
                "success": false,
                "message": state
                    .repo
                    .redact_diagnostic(&format!("xHamster 自动登录异常 ({err})")),
            });
        }
    };
    let options = LoginOptions {
        proxy_url: settings.normalized_proxy(),
        timeout: settings.request_timeout,
        yescaptcha_enabled: settings.yescaptcha_enabled,
        yescaptcha_client_key: settings.yescaptcha_client_key.clone(),
        yescaptcha_api_base: captcha::DEFAULT_API_BASE.to_owned(),
        yescaptcha_task_type: settings.yescaptcha_xh_task_type.clone(),
        yescaptcha_timeout_seconds: settings.yescaptcha_timeout_seconds,
        on_log: Some(events_log_callback(&state)),
        cancel: None,
        on_success: None,
        deps: state.cookie_ops_deps(),
    };
    let result =
        login_xhamster_and_get_cookies(&settings.xh_username, &settings.xh_password, options).await;
    if !result.success {
        return cookie_refresh_failure(&state, "xh", &settings, &result.message).await;
    }
    let resolved_user =
        prefer_cased_username(&result.logged_in_username, &settings.xh_logged_in_username);
    match state
        .repo
        .save_refreshed_cookie("xh", &settings, &result.cookie_str, &resolved_user)
        .await
    {
        Ok(Some(_)) => {}
        Ok(None) | Err(_) => {
            return json!({"success": false, "message": "登录期间连接配置已变更，请重试"});
        }
    }
    state
        .runtime
        .set_xh_cookie_status(Some(true), format_cookie_valid_message(&resolved_user));
    state.events.broadcast("overview_changed", json!({}));
    json!({
        "success": true,
        "logged_in_username": resolved_user,
        "message": state.repo.redact_diagnostic(&result.message),
    })
}

pub async fn refresh_xh_cookie(
    State(state): State<AppState>,
    RawQuery(raw_query): RawQuery,
) -> AppResult<Json<Value>> {
    let params = parse_query(raw_query.as_deref());
    let wait = match query_get(&params, "wait") {
        None => false,
        Some(raw) => {
            parse_bool_param(raw).ok_or_else(|| query_validation_error("wait 必须是布尔值"))?
        }
    };
    let runner_state = state.clone();
    let result = state
        .logins
        .start(
            "xhamster",
            move || {
                let state = runner_state.clone();
                async move { perform_xh_cookie_refresh(state).await }
            },
            wait,
        )
        .await;
    Ok(Json(result))
}

pub async fn xh_cookie_refresh_status(State(state): State<AppState>) -> Json<Value> {
    Json(state.logins.snapshot("xhamster"))
}

pub async fn get_rclone_remotes(State(state): State<AppState>) -> AppResult<Json<Value>> {
    let settings = state.repo.get_settings().await?;
    let remotes = list_rclone_remotes(&settings, None).await;
    Ok(Json(json!({"remotes": remotes})))
}

pub async fn test_rclone(State(state): State<AppState>) -> AppResult<Json<Value>> {
    let settings = state.repo.get_settings().await?;
    let (ok, message, mut results) = test_rclone_remotes(&settings).await;
    let healthy: Vec<String> = results
        .iter()
        .filter(|result| result.ok && !result.remote.is_empty())
        .map(|result| result.remote.clone())
        .collect();
    if !healthy.is_empty() {
        state.clear_remote_cooldowns(Some(&healthy));
    }
    for result in &mut results {
        result.message = settings.redact_diagnostic(&result.message);
    }
    Ok(Json(json!({
        "ok": ok,
        "message": settings.redact_diagnostic(&message),
        "results": results,
    })))
}

pub async fn test_yescaptcha(State(state): State<AppState>) -> AppResult<Json<Value>> {
    let settings = state.repo.get_settings().await?;
    if settings.yescaptcha_client_key.trim().is_empty() {
        return Ok(Json(json!({
            "ok": false,
            "message": "未配置 YesCaptcha ClientKey",
        })));
    }
    let api_base = state
        .yescaptcha_api_base()
        .unwrap_or_else(|| captcha::DEFAULT_API_BASE.to_owned());
    let poster = state.captcha_poster();
    match get_yescaptcha_balance_with(
        &settings.yescaptcha_client_key,
        &api_base,
        20.0,
        poster.as_ref(),
    )
    .await
    {
        Ok(balance) => Ok(Json(json!({
            "ok": true,
            "balance": balance,
            "message": format!("YesCaptcha 连接成功，账户余额 {balance} 点"),
        }))),
        Err(err) => Ok(Json(json!({
            "ok": false,
            "message": settings.redact_diagnostic(&err.to_string()),
        }))),
    }
}
