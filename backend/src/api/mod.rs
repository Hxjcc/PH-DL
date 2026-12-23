//! HTTP router assembly, middleware, security headers, and health endpoint.

use std::convert::Infallible;
use std::net::SocketAddr;

use axum::extract::{ConnectInfo, FromRequestParts, Request, State, connect_info::MockConnectInfo};
use axum::http::request::Parts;
use axum::http::{HeaderMap, HeaderValue, Method, StatusCode};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use serde_json::json;
use tower_http::cors::{AllowHeaders, AllowMethods, CorsLayer};
use tower_http::trace::TraceLayer;

use crate::APP_VERSION;
use crate::config::EnvSettings;
use crate::error::AppError;
use crate::state::AppState;

pub mod auth;
pub mod jobs;
pub mod overview;
pub mod settings;
pub mod targets;
pub mod videos;
pub mod ws;

/// Direct peer address for login rate limiting, tolerant of test harnesses
/// without `ConnectInfo` extensions.
pub struct DirectClientIp(pub String);

impl<S: Send + Sync> FromRequestParts<S> for DirectClientIp {
    type Rejection = Infallible;

    async fn from_request_parts(parts: &mut Parts, _state: &S) -> Result<Self, Self::Rejection> {
        let addr = parts
            .extensions
            .get::<ConnectInfo<SocketAddr>>()
            .map(|info| info.0)
            .or_else(|| {
                parts
                    .extensions
                    .get::<MockConnectInfo<SocketAddr>>()
                    .map(|info| info.0)
            });
        Ok(Self(
            addr.map(|addr| addr.ip().to_string())
                .unwrap_or_else(|| "unknown".to_owned()),
        ))
    }
}

/// FastAPI-compatible helper for invalid query parameter values.
pub(crate) fn query_validation_error(message: impl Into<String>) -> AppError {
    AppError::UnprocessableEntity(message.into())
}

/// Parse an `application/x-www-form-urlencoded` query string preserving pairs.
pub(crate) fn parse_query(raw: Option<&str>) -> Vec<(String, String)> {
    url::form_urlencoded::parse(raw.unwrap_or("").as_bytes())
        .into_owned()
        .collect()
}

pub(crate) fn query_get<'a>(params: &'a [(String, String)], key: &str) -> Option<&'a str> {
    params
        .iter()
        .find(|(name, _)| name == key)
        .map(|(_, value)| value.as_str())
}

pub(crate) fn parse_bool_param(raw: &str) -> Option<bool> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "1" | "true" | "t" | "yes" | "y" | "on" => Some(true),
        "0" | "false" | "f" | "no" | "n" | "off" => Some(false),
        _ => None,
    }
}

pub(crate) fn parse_i64_param(raw: &str) -> Option<i64> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return None;
    }
    trimmed.parse::<i64>().ok()
}

pub(crate) fn json_response(status: StatusCode, value: serde_json::Value) -> Response {
    (status, Json(value)).into_response()
}

async fn health(State(state): State<AppState>) -> Response {
    if !state.tasks.queue_recovered() {
        return json_response(
            StatusCode::SERVICE_UNAVAILABLE,
            json!({"status": "queue_recovering", "version": APP_VERSION}),
        );
    }
    if state.runtime.worker_healthy() && state.tasks.worker_healthy() {
        json_response(
            StatusCode::OK,
            json!({"status": "ok", "version": APP_VERSION}),
        )
    } else {
        json_response(
            StatusCode::SERVICE_UNAVAILABLE,
            json!({"status": "worker_unavailable", "version": APP_VERSION}),
        )
    }
}

/// Build the full Phase 1B+ application router around shared state.
pub fn build_router(state: AppState) -> Router {
    let allowed_origins: Vec<HeaderValue> = state
        .env
        .parsed_allowed_origins()
        .iter()
        .filter_map(|origin| origin.parse::<HeaderValue>().ok())
        .collect();

    let protected = Router::new()
        .route("/api/overview", get(overview::get_overview))
        .route("/api/subscriptions", get(overview::get_subscriptions))
        .route(
            "/api/subscriptions/unsubscribe",
            post(overview::unsubscribe_subscription),
        )
        .route(
            "/api/settings",
            get(settings::get_settings).put(settings::update_settings),
        )
        .route("/api/settings/cookie/test", post(settings::test_cookie))
        .route("/api/settings/cookie/import", post(settings::import_cookie))
        .route(
            "/api/settings/cookie/refresh",
            post(settings::refresh_cookie),
        )
        .route(
            "/api/settings/cookie/refresh/status",
            get(settings::cookie_refresh_status),
        )
        .route(
            "/api/settings/xh-cookie/test",
            post(settings::test_xh_cookie),
        )
        .route(
            "/api/settings/xh-cookie/import",
            post(settings::import_xh_cookie),
        )
        .route(
            "/api/settings/xh-cookie/refresh",
            post(settings::refresh_xh_cookie),
        )
        .route(
            "/api/settings/xh-cookie/refresh/status",
            get(settings::xh_cookie_refresh_status),
        )
        .route(
            "/api/settings/yescaptcha/test",
            post(settings::test_yescaptcha),
        )
        .route(
            "/api/settings/rclone/remotes",
            get(settings::get_rclone_remotes),
        )
        .route("/api/settings/rclone/test", post(settings::test_rclone))
        .route(
            "/api/settings/avatar",
            post(settings::upload_account_avatar)
                .layer(axum::extract::DefaultBodyLimit::max(
                    settings::MAX_AVATAR_JSON_BYTES,
                ))
                .get(settings::get_account_avatar)
                .delete(settings::delete_account_avatar),
        )
        .route(
            "/api/settings/logs",
            get(settings::get_recent_logs).delete(settings::clear_logs),
        )
        .route("/api/settings/notify/test", post(settings::test_notify))
        .route(
            "/api/targets",
            get(targets::list_targets).post(targets::create_target),
        )
        .route("/api/targets/batch", post(targets::batch_create_targets))
        .route("/api/targets/run-update", post(targets::run_update))
        .route(
            "/api/targets/{target_id}/sync-baseline",
            post(targets::sync_baseline),
        )
        .route(
            "/api/targets/{target_id}/avatar/{version}",
            get(targets::get_target_avatar),
        )
        .route(
            "/api/targets/{target_id}",
            axum::routing::patch(targets::update_target).delete(targets::delete_target),
        )
        .route("/api/videos", get(videos::list_videos))
        .route(
            "/api/videos/metadata/enrich",
            post(videos::enrich_baseline_metadata),
        )
        .route(
            "/api/videos/batch-delete",
            post(videos::batch_delete_video_records),
        )
        .route(
            "/api/videos/{viewkey}/redownload",
            post(videos::redownload_video),
        )
        .route(
            "/api/videos/{viewkey}/playback",
            get(videos::resolve_video_playback),
        )
        .route(
            "/api/videos/{viewkey}/playback/{ticket}/{index}",
            get(videos::stream_video_playback),
        )
        .route(
            "/api/videos/{viewkey}/playback/{ticket}/{index}/playlist.m3u8",
            get(videos::stream_video_playback_playlist),
        )
        .route(
            "/api/videos/{viewkey}/playback/{ticket}/{index}/seg/{seg_id}",
            get(videos::stream_video_playback_segment),
        )
        .route(
            "/api/videos/{viewkey}",
            axum::routing::delete(videos::delete_video_record),
        )
        .route(
            "/api/jobs",
            get(jobs::list_jobs).post(jobs::create_download_job),
        )
        .route(
            "/api/jobs/temp-files",
            get(jobs::get_temp_files).delete(jobs::clear_temp_files),
        )
        .route("/api/jobs/temp-files/resume", post(jobs::resume_temp_files))
        .route("/api/jobs/batch-delete", post(jobs::batch_delete_jobs))
        .route("/api/jobs/{job_id}/cancel", post(jobs::cancel_job))
        .route(
            "/api/jobs/{job_id}/retry-failed",
            post(jobs::retry_failed_items),
        )
        .route(
            "/api/jobs/{job_id}",
            get(jobs::get_job_detail).delete(jobs::delete_job),
        )
        .route_layer(middleware::from_fn_with_state(
            state.clone(),
            require_auth_middleware,
        ));

    let mut router = Router::new()
        .route("/api/health", get(health))
        .route("/api/auth/login", post(auth::login))
        .route("/api/auth/logout", post(auth::logout))
        .route("/api/auth/me", get(auth::me))
        .route("/api/ws", get(ws::ws_handler))
        .merge(protected)
        .with_state(state.clone());

    if !allowed_origins.is_empty() {
        router = router.layer(
            CorsLayer::new()
                .allow_origin(allowed_origins)
                .allow_credentials(true)
                .allow_methods(AllowMethods::mirror_request())
                .allow_headers(AllowHeaders::mirror_request()),
        );
    }

    router
        .layer(TraceLayer::new_for_http())
        .layer(middleware::from_fn_with_state(state, security_and_origin))
}

/// Build the application router for the current Phase 0 compatibility surface.
pub fn build_app(settings: &EnvSettings) -> Router {
    build_router(AppState::lightweight(settings.clone()))
}

async fn require_auth_middleware(
    State(state): State<AppState>,
    request: Request,
    next: Next,
) -> Response {
    match state.auth.require_auth(request.headers()) {
        Ok(()) => next.run(request).await,
        Err(err) => err.into_response(),
    }
}

async fn security_and_origin(
    State(state): State<AppState>,
    request: Request,
    next: Next,
) -> Response {
    let api_request = request.uri().path().starts_with("/api/");
    let is_mutating = matches!(
        *request.method(),
        Method::POST | Method::PUT | Method::PATCH | Method::DELETE
    );
    let allowed_origins = state.env.parsed_allowed_origins();
    let forbidden = api_request
        && is_mutating
        && !crate::auth::verify_origin(request.headers(), &allowed_origins);
    let mut response = if forbidden {
        AppError::Forbidden("请求来源不受信任".to_owned()).into_response()
    } else {
        next.run(request).await
    };
    let headers = response.headers_mut();
    set_if_absent(headers, "x-content-type-options", "nosniff");
    set_if_absent(headers, "x-frame-options", "DENY");
    set_if_absent(headers, "referrer-policy", "no-referrer");
    if api_request {
        set_if_absent(headers, "cache-control", "private, no-store");
    }
    response
}

fn set_if_absent(headers: &mut HeaderMap, name: &'static str, value: &'static str) {
    if !headers.contains_key(name) {
        headers.insert(name, HeaderValue::from_static(value));
    }
}
