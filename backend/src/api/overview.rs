//! System overview endpoint (`/api/overview`).

use axum::Json;
use axum::extract::{RawQuery, State};
use serde::Deserialize;
use serde_json::{Map, Value, json};

use crate::config::RuntimeSettings;
use crate::db::repo::normalize_site;
use crate::error::{AppError, AppResult};
use crate::parsers::client::{TaskHttpClientConfig, TaskHttpContext};
use crate::parsers::pornhub::target::{
    SubscribeResult, SubscriptionFetchError, fetch_subscriptions, unsubscribe_pornhub_target,
};
use crate::parsers::xhamster::subscriptions::{
    XhSubscribeEntity, fetch_xhamster_subscriptions_detailed, unsubscribe_xhamster_target,
};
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
                    "entities": item.unsubscribe_entities(),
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

fn default_unsub_site() -> String {
    "pornhub".to_owned()
}

#[derive(Debug, Deserialize)]
pub struct UnsubscribeRequest {
    #[serde(default = "default_unsub_site")]
    pub site: String,
    #[serde(rename = "type", default)]
    pub target_type: String,
    #[serde(default)]
    pub username: String,
    #[serde(default)]
    pub bound_username: String,
    #[serde(default)]
    pub display_name: String,
    #[serde(default)]
    pub entities: Vec<XhSubscribeEntity>,
    #[serde(default)]
    pub remove_target: bool,
    #[serde(default)]
    pub remove_target_ids: Option<Vec<i64>>,
}

pub(crate) async fn execute_site_unsubscribe(
    state: &AppState,
    settings: &RuntimeSettings,
    site: &str,
    target_type: &str,
    username: &str,
    bound_username: &str,
    hinted_entities: &[XhSubscribeEntity],
) -> AppResult<SubscribeResult> {
    let norm_site = normalize_site(site);
    if norm_site == "xhamster" {
        let xh_cookie = settings.xh_cookie.trim();
        if xh_cookie.is_empty() {
            return Ok(SubscribeResult {
                ok: false,
                status: "login_required".to_owned(),
                message: "请前往【系统设置 → Cookie 与账号】刷新 xHamster 登录或导入有效 Cookie"
                    .to_owned(),
                avatar_url: String::new(),
                profile_path: String::new(),
            });
        }
        let ctx = subscriptions_context(state, settings, "xhamster", xh_cookie)?;
        return Ok(unsubscribe_xhamster_target(
            &ctx,
            target_type,
            username,
            bound_username,
            hinted_entities,
            settings.request_timeout,
        )
        .await);
    }

    let ph_cookie = settings.ph_cookie.trim();
    if ph_cookie.is_empty() {
        return Ok(SubscribeResult {
            ok: false,
            status: "login_required".to_owned(),
            message: "请先在【系统设置】中配置有效 PornHub Cookie".to_owned(),
            avatar_url: String::new(),
            profile_path: String::new(),
        });
    }
    let logged_in_user = if !settings.ph_logged_in_username.trim().is_empty() {
        settings.ph_logged_in_username.trim()
    } else {
        settings.ph_username.trim()
    };
    let ctx = subscriptions_context(state, settings, "pornhub", ph_cookie)?;
    Ok(unsubscribe_pornhub_target(
        &ctx,
        target_type,
        username,
        logged_in_user,
        &settings.selectors,
        settings.request_timeout,
    )
    .await)
}

pub async fn unsubscribe_subscription(
    State(state): State<AppState>,
    Json(payload): Json<UnsubscribeRequest>,
) -> AppResult<Json<Value>> {
    let norm_site = normalize_site(&payload.site);
    if !matches!(
        payload.site.trim().to_ascii_lowercase().as_str(),
        "pornhub" | "ph" | "xhamster" | "xh"
    ) {
        return Err(AppError::BadRequest("不支持的订阅站点".to_owned()));
    }
    let mut norm_type = payload.target_type.trim().to_lowercase();
    if norm_type == "user" {
        norm_type = "users".to_owned();
    }
    let norm_user = payload.username.trim().to_owned();
    let norm_bound = payload.bound_username.trim().to_owned();
    if matches!(norm_type.as_str(), "liked" | "favorites") || norm_user == "_currentUser_" {
        return Err(AppError::BadRequest("该类型不支持取消站内订阅".to_owned()));
    }
    if norm_user.is_empty() && (norm_site != "xhamster" || payload.entities.is_empty()) {
        return Err(AppError::BadRequest("缺少要取消订阅的用户名".to_owned()));
    }

    let targets = if payload.remove_target {
        let supported = match norm_site.as_str() {
            "xhamster" => matches!(
                norm_type.as_str(),
                "creator" | "pornstar" | "users" | "channel"
            ),
            _ => matches!(norm_type.as_str(), "model" | "pornstar"),
        };
        if !supported || norm_user.is_empty() {
            return Err(AppError::BadRequest("无法确认要移除的本地目标".to_owned()));
        }
        let targets = state
            .repo
            .subscription_targets(&norm_site, &norm_type, &norm_user, &norm_bound)
            .await?;
        if let Some(ids) = &payload.remove_target_ids
            && (ids.len() != targets.len() || targets.iter().any(|t| !ids.contains(&t.id)))
        {
            return Err(AppError::Conflict(
                "追更目标已变更，请刷新后重新确认".to_owned(),
            ));
        }
        targets
    } else {
        Vec::new()
    };
    let settings = state.repo.get_settings().await?;
    let result = execute_site_unsubscribe(
        &state,
        &settings,
        &norm_site,
        &norm_type,
        &norm_user,
        &norm_bound,
        &payload.entities,
    )
    .await?;

    let display = if !payload.display_name.trim().is_empty() {
        payload.display_name.trim().to_owned()
    } else if !norm_user.is_empty() {
        norm_user.clone()
    } else {
        "目标".to_owned()
    };
    let site_label = if norm_site == "xhamster" {
        "xHamster"
    } else {
        "PornHub"
    };

    if !result.ok
        || !matches!(
            result.status.as_str(),
            "unsubscribed" | "already_unsubscribed"
        )
    {
        let msg = settings.redact_diagnostic(&result.message);
        state.events.emit_log(
            "WARNING",
            &format!("[站内取消订阅失败] {site_label} {display}: {msg}"),
            None,
        );
        if result.status == "login_required" {
            return Err(AppError::BadRequest(msg));
        }
        return Err(AppError::BadGateway(msg));
    }

    let mut removed_target_ids = Vec::new();
    let mut removal_error = None;
    if !targets.is_empty() {
        match state.repo.delete_subscription_targets(targets).await {
            Ok(ids) => removed_target_ids = ids,
            Err(_) => {
                let warning = "站内已取消订阅，本地追更目标未移除，请刷新后确认";
                state.events.emit_log("WARNING", warning, None);
                removal_error = Some(warning);
            }
        }
        let data_dir = state.env.resolved_data_dir();
        for &tid in &removed_target_ids {
            state
                .avatars
                .remove_target_avatar_files(&data_dir, tid)
                .await;
        }
        if !removed_target_ids.is_empty() {
            state.events.broadcast("history_changed", json!({}));
            state
                .events
                .broadcast("targets_changed", json!({"affects_history": false}));
            state.events.broadcast("overview_changed", json!({}));
        }
    }

    state.events.broadcast("subscriptions_changed", json!({}));
    state.events.emit_log(
        "INFO",
        &format!(
            "[站内取消订阅] {site_label} {display}: {}",
            settings.redact_diagnostic(&result.message)
        ),
        None,
    );

    Ok(Json(json!({
        "ok": true,
        "status": result.status,
        "message": result.message,
        "removed_target_ids": removed_target_ids,
        "removal_error": removal_error,
    })))
}
