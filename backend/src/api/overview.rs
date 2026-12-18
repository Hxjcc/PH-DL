//! System overview endpoint (`/api/overview`).

use axum::Json;
use axum::extract::{RawQuery, State};
use serde_json::{Map, Value, json};

use crate::config::RuntimeSettings;
use crate::db::repo::normalize_site;
use crate::error::{AppError, AppResult};
use crate::parsers::client::{TaskHttpClientConfig, TaskHttpContext};
use crate::parsers::pornhub::target::{SubscriptionFetchError, fetch_subscriptions};
use crate::parsers::xhamster::subscriptions::fetch_xhamster_subscriptions_detailed;
use crate::state::{AppState, CookieStatus};

use super::{parse_query, query_get};

fn cookie_overview(configured: bool, username: &str, status: &CookieStatus) -> Value {
    let mut object = Map::new();
    object.insert("configured".to_owned(), Value::Bool(configured));
    object.insert(
        "username".to_owned(),
        Value::String(username.trim().to_owned()),
    );
    object.insert(
        "valid".to_owned(),
        status.valid.map(Value::Bool).unwrap_or(Value::Null),
    );
    object.insert("message".to_owned(), Value::String(status.message.clone()));
    Value::Object(object)
}

pub async fn get_overview(State(state): State<AppState>) -> AppResult<Json<Value>> {
    let settings = state.repo.get_settings().await?;
    let video_stats = state.repo.get_video_stats_all().await?;
    let (targets_total, targets_enabled) = state.repo.count_targets().await?;
    let next_run = state.scheduler_next_run_iso().await;
    let temp_files_count = state.temp_files_count().await;
    let (disk_free_bytes, disk_total_bytes) = state.disk_usage_for_data_dir().await;

    let job_id = state.runtime.current_job_id();
    let current_job = if let Some(job_id) = job_id {
        state.repo.get_job(job_id).await?
    } else {
        None
    };
    let running = job_id.is_some() && job_id == state.runtime.current_job_id();
    let current_job_value = if running && let Some(job) = &current_job {
        Value::Object(state.events.job_summary(job))
    } else {
        Value::Null
    };
    let cancelling_job_id = if running && state.runtime.cancelling_job_id() == job_id {
        job_id.map(Value::from).unwrap_or(Value::Null)
    } else {
        Value::Null
    };

    let account_username_raw = if !settings.ph_logged_in_username.is_empty() {
        &settings.ph_logged_in_username
    } else {
        &settings.ph_username
    };
    let avatar_url = if settings.account_avatar_version.is_empty() {
        String::new()
    } else {
        format!("/api/settings/avatar?v={}", settings.account_avatar_version)
    };

    let cookie = cookie_overview(
        !settings.ph_cookie.trim().is_empty(),
        &settings.ph_logged_in_username,
        &state.runtime.cookie_status(),
    );
    let xh_cookie = cookie_overview(
        !settings.xh_cookie.trim().is_empty(),
        &settings.xh_logged_in_username,
        &state.runtime.xh_cookie_status(),
    );

    Ok(Json(json!({
        "running": running,
        "current_job": current_job_value,
        "cancelling_job_id": cancelling_job_id,
        "queued_count": state.runtime.queued_count(),
        "account": {
            "username": account_username_raw.trim(),
            "avatar_url": avatar_url,
        },
        "cookie": cookie,
        "xh_cookie": xh_cookie,
        "schedule": {
            "enabled": settings.schedule_enabled,
            "time": settings.schedule_time,
            "scan_mode": settings.update_scan_mode,
            "next_run_at": next_run,
        },
        "uploader_enabled": settings.uploader_enabled,
        "event_loop": state.loop_monitor.snapshot(),
        "targets_total": targets_total,
        "targets_enabled": targets_enabled,
        "videos": Value::Object(video_stats),
        "temp_files_count": temp_files_count,
        "disk": {
            "free_bytes": disk_free_bytes,
            "total_bytes": disk_total_bytes,
        },
    })))
}

fn subscriptions_context(
    state: &AppState,
    settings: &RuntimeSettings,
    site: &str,
    cookie: &str,
) -> AppResult<TaskHttpContext> {
    let mut config = TaskHttpClientConfig::default()
        .site(site)
        .cookie_str(cookie)
        .concurrency(2)
        .timeout_secs(settings.request_timeout)
        .max_retries(usize::try_from(settings.max_retries_page_fetch).unwrap_or(0));
    if let Some(proxy) = settings.normalized_proxy() {
        config = config.proxy_url(proxy);
    }
    if let Some(transport) = state.parser_transport() {
        config = config.transport(transport);
    }
    TaskHttpContext::new(config)
        .map_err(|err| AppError::BadGateway(settings.redact_diagnostic(&err.to_string())))
}

pub async fn get_subscriptions(
    State(state): State<AppState>,
    RawQuery(raw_query): RawQuery,
) -> AppResult<Json<Value>> {
    let params = parse_query(raw_query.as_deref());
    let requested_username = query_get(&params, "username").unwrap_or("").to_owned();
    let requested_site = query_get(&params, "site").unwrap_or("pornhub");
    let settings = state.repo.get_settings().await?;
    let norm_site = normalize_site(requested_site);

    if norm_site == "xhamster" {
        let xh_cookie = settings.xh_cookie.trim();
        if xh_cookie.is_empty() {
            return Err(AppError::BadRequest(
                "请前往【系统设置 → Cookie 与账号】刷新 xHamster 登录或导入有效 Cookie".to_owned(),
            ));
        }
        let ctx = subscriptions_context(&state, &settings, "xhamster", xh_cookie)?;
        let subs = fetch_xhamster_subscriptions_detailed(&ctx, settings.request_timeout)
            .await
            .map_err(|SubscriptionFetchError(message)| AppError::BadGateway(message))?;
        let warning = subs.warning.clone();
        let username_source = if !settings.xh_logged_in_username.is_empty() {
            &settings.xh_logged_in_username
        } else {
            &settings.xh_username
        };
        let subscriptions: Vec<Value> = subs
            .items
            .iter()
            .map(|item| {
                json!({
                    "site": "xhamster",
                    "type": item.target_type,
                    "username": item.username,
                    "display_name": item.display_name,
                    "avatar_url": item.avatar_url,
                    "bound_username": item.bound_username,
                    "bound_display_name": item.bound_display_name,
                })
            })
            .collect();
        return Ok(Json(json!({
            "complete": warning.is_empty(),
            "warning": warning,
            "site": "xhamster",
            "username": username_source.trim(),
            "subscriptions": subscriptions,
        })));
    }

    let mut source_user = requested_username.trim().to_owned();
    if source_user.is_empty() {
        source_user = settings.ph_logged_in_username.trim().to_owned();
    }
    if source_user.is_empty() {
        return Err(AppError::BadRequest(
            "未指定源用户名，请填写用户名或在【系统设置】中配置已登录用户名".to_owned(),
        ));
    }
    if settings.ph_cookie.trim().is_empty() {
        return Err(AppError::BadRequest(
            "请先在【系统设置】中配置有效 Cookie".to_owned(),
        ));
    }
    let ctx = subscriptions_context(&state, &settings, "pornhub", &settings.ph_cookie)?;
    let subs = fetch_subscriptions(
        &ctx,
        &source_user,
        &settings.selectors,
        settings.request_timeout,
    )
    .await
    .map_err(|SubscriptionFetchError(message)| AppError::BadGateway(message))?;
    let warning = subs.warning.clone();
    let subscriptions: Vec<Value> = subs
        .items
        .iter()
        .map(|(target_type, username, display_name, avatar_url)| {
            json!({
                "type": target_type,
                "username": username,
                "display_name": display_name,
                "avatar_url": avatar_url,
            })
        })
        .collect();
    Ok(Json(json!({
        "complete": warning.is_empty(),
        "warning": warning,
        "site": "pornhub",
        "username": source_user,
        "subscriptions": subscriptions,
    })))
}
