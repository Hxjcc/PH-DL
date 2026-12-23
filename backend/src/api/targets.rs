//! Target CRUD, batch upsert, and cached target avatar endpoints.

use std::collections::{HashMap, HashSet};
use std::sync::LazyLock;

use axum::Json;
use axum::body::{Body, Bytes};
use axum::extract::{Path, RawQuery, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode};
use axum::response::Response;
use regex::Regex;
use serde::Deserialize;
use serde_json::{Map, Value, json};

use super::{parse_query, query_get};

use crate::config::RuntimeSettings;
use crate::db::repo::targets::{TARGET_META_BASELINE_REUSED, TARGET_META_CREATED};
use crate::db::repo::{TargetUpsert, normalize_site};
use crate::error::{AppError, AppResult, is_sqlite_integrity_error};
use crate::parsers::client::{TaskHttpClientConfig, TaskHttpContext};
use crate::parsers::list_scanner::parse_page_specs;
use crate::parsers::pornhub::target::resolve_target_type;
use crate::parsers::xhamster::profile::resolve_xhamster_target_with_profile;
use crate::services::avatar_cache::{
    attach_avatar_cache_url, find_cached_target_avatar, is_valid_avatar_version,
};
use crate::state::{AppState, TargetProbeMode, TargetProbeResult};

static INVALID_USERNAME_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"[/\\:?#\s]").expect("invalid username regex"));

const VALID_PH_TYPES: [&str; 5] = ["auto", "model", "pornstar", "favorites", "liked"];
const VALID_XH_TYPES: [&str; 6] = [
    "auto",
    "creator",
    "pornstar",
    "users",
    "channel",
    "favorites",
];

fn default_site() -> String {
    "pornhub".to_owned()
}

fn default_auto() -> String {
    "auto".to_owned()
}

fn default_enabled() -> bool {
    true
}

fn default_batch_type() -> String {
    "model".to_owned()
}

fn default_baseline_pages_all() -> String {
    "all".to_owned()
}

#[derive(Debug, Deserialize)]
pub struct TargetCreateRequest {
    #[serde(default = "default_site")]
    pub site: String,
    #[serde(default)]
    pub username: String,
    #[serde(default = "default_auto")]
    pub target_type: String,
    #[serde(default)]
    pub display_name: String,
    #[serde(default = "default_enabled")]
    pub enabled: bool,
    #[serde(default)]
    pub preferred_quality: String,
    #[serde(default)]
    pub init_baseline: bool,
    #[serde(default)]
    pub baseline_pages: String,
}

#[derive(Debug, Deserialize)]
pub struct TargetBatchItem {
    #[serde(default = "default_site")]
    pub site: String,
    pub username: String,
    #[serde(default = "default_batch_type")]
    pub target_type: String,
    #[serde(default)]
    pub display_name: String,
    #[serde(default)]
    pub avatar_url: String,
    #[serde(default)]
    pub preferred_quality: String,
}

#[derive(Debug, Deserialize)]
pub struct TargetBatchCreateRequest {
    #[serde(default)]
    pub items: Vec<TargetBatchItem>,
    #[serde(default)]
    pub init_baseline: bool,
    #[serde(default = "default_baseline_pages_all")]
    pub baseline_pages: String,
}

#[derive(Debug, Default, Deserialize)]
pub struct TargetUpdateRequest {
    pub enabled: Option<bool>,
    pub username: Option<String>,
    pub target_type: Option<String>,
    pub preferred_quality: Option<String>,
    pub display_name: Option<String>,
}

fn default_auto_download() -> bool {
    true
}

#[derive(Debug, Deserialize)]
pub struct RunUpdateRequest {
    #[serde(default)]
    pub target_ids: Option<Vec<i64>>,
    #[serde(default = "default_auto_download")]
    pub auto_download: bool,
}

impl Default for RunUpdateRequest {
    fn default() -> Self {
        Self {
            target_ids: None,
            auto_download: true,
        }
    }
}

fn validate_target_username(uname: &str) -> AppResult<()> {
    if !uname.is_empty() && INVALID_USERNAME_RE.is_match(uname) {
        return Err(AppError::BadRequest(format!(
            "用户名格式无效 '{uname}'：请输入博主用户名，不要粘贴视频或频道链接"
        )));
    }
    Ok(())
}

fn validate_baseline_pages(pages: &str) -> AppResult<()> {
    parse_page_specs(Some(pages)).map_err(AppError::BadRequest)?;
    Ok(())
}

async fn enqueue_baseline_job(
    state: &AppState,
    target: &Map<String, Value>,
    pages: &str,
) -> AppResult<Option<Value>> {
    let Some(target_id) = target.get("id").and_then(Value::as_i64) else {
        return Ok(None);
    };
    let label_name = target
        .get("display_name")
        .and_then(Value::as_str)
        .filter(|name| !name.is_empty())
        .or_else(|| target.get("username").and_then(Value::as_str))
        .unwrap_or("");
    let target_type = target
        .get("target_type")
        .and_then(Value::as_str)
        .unwrap_or("");
    let label = format!("初始化基线: {label_name} ({target_type})");
    let mut params = Map::new();
    params.insert("target_id".to_owned(), Value::from(target_id));
    params.insert("pages".to_owned(), Value::String(pages.to_owned()));
    state
        .enqueue_job("baseline_sync", &label, params, "manual")
        .await
}

fn target_json(target: &Map<String, Value>) -> Value {
    let mut attached = attach_avatar_cache_url(target);
    // Upsert outcome markers are internal to the request and never serialized.
    attached.remove(TARGET_META_CREATED);
    attached.remove(TARGET_META_BASELINE_REUSED);
    Value::Object(attached)
}

/// Type-insensitive identity bucket matching `TARGET_IDENTITY_TYPE` in the
/// database schema: PornHub `model`/`pornstar` collapse to `model`, xHamster
/// `creator`/`pornstar` collapse to `creator`.
fn canonical_identity_type(site: &str, target_type: &str) -> String {
    match (site, target_type.trim().to_lowercase().as_str()) {
        ("pornhub", "model" | "pornstar") => "model".to_owned(),
        ("xhamster", "creator" | "pornstar") => "creator".to_owned(),
        (_, other) => other.to_owned(),
    }
}

struct PreparedBatchTarget {
    site: String,
    username: String,
    target_type: String,
    display_name: String,
    avatar_url: String,
    preferred_quality: String,
}

fn build_probe_context(
    state: &AppState,
    settings: &RuntimeSettings,
    site: &str,
    concurrency: usize,
    timeout: f64,
) -> Option<TaskHttpContext> {
    let mut config = TaskHttpClientConfig::default()
        .site(site)
        .cookie_str(if site == "xhamster" {
            settings.xh_cookie.clone()
        } else {
            settings.ph_cookie.clone()
        })
        .concurrency(concurrency)
        .timeout_secs(timeout)
        .max_retries(1);
    if let Some(proxy) = settings.normalized_proxy() {
        config = config.proxy_url(proxy);
    }
    if let Some(transport) = state.parser_transport() {
        config = config.transport(transport);
    }
    TaskHttpContext::new(config).ok()
}

fn effective_probe_mode(state: &AppState) -> TargetProbeMode {
    match state.target_probe_mode() {
        TargetProbeMode::Auto => {
            if state.parser_transport().is_some() {
                TargetProbeMode::Real
            } else {
                TargetProbeMode::Fallback
            }
        }
        other => other,
    }
}

async fn probe_target(
    state: &AppState,
    site: &str,
    username: &str,
    settings: &RuntimeSettings,
    concurrency: usize,
) -> TargetProbeResult {
    match effective_probe_mode(state) {
        TargetProbeMode::Auto | TargetProbeMode::Fallback => TargetProbeResult::default(),
        TargetProbeMode::Hook(hook) => {
            let cookie = if site == "xhamster" {
                settings.xh_cookie.clone()
            } else {
                settings.ph_cookie.clone()
            };
            hook(
                site.to_owned(),
                username.to_owned(),
                settings.normalized_proxy(),
                cookie,
            )
            .await
        }
        TargetProbeMode::Real => {
            let timeout = settings.request_timeout.min(10.0);
            let Some(ctx) = build_probe_context(state, settings, site, concurrency, timeout) else {
                return TargetProbeResult::default();
            };
            if site == "xhamster" {
                match resolve_xhamster_target_with_profile(&ctx, username, None, timeout, None)
                    .await
                {
                    Some((target_type, resolved_username, display_name, avatar_url)) => {
                        TargetProbeResult {
                            detected_type: Some(target_type),
                            username: Some(resolved_username),
                            display_name,
                            avatar_url,
                        }
                    }
                    None => TargetProbeResult::default(),
                }
            } else {
                let detected = resolve_target_type(&ctx, username, None, timeout).await;
                TargetProbeResult {
                    detected_type: detected,
                    ..TargetProbeResult::default()
                }
            }
        }
    }
}

fn no_store_404() -> Response {
    let mut response = Response::new(Body::empty());
    *response.status_mut() = StatusCode::NOT_FOUND;
    response
        .headers_mut()
        .insert("cache-control", HeaderValue::from_static("no-store"));
    response
}

pub async fn list_targets(State(state): State<AppState>) -> AppResult<Json<Value>> {
    let targets = state.repo.list_targets().await?;
    let items: Vec<Value> = targets.iter().map(target_json).collect();
    Ok(Json(json!({"items": items})))
}

pub async fn get_target_avatar(
    State(state): State<AppState>,
    Path((target_id, version)): Path<(i64, String)>,
    headers: HeaderMap,
) -> Response {
    if target_id <= 0 || !is_valid_avatar_version(&version) {
        return no_store_404();
    }
    let etag = format!("\"{version}\"");
    let data_dir = state.env.resolved_data_dir();
    if headers
        .get("if-none-match")
        .and_then(|value| value.to_str().ok())
        .map(str::trim)
        == Some(etag.as_str())
    {
        let dir_check = data_dir.clone();
        let ver_check = version.clone();
        let has_cached = tokio::task::spawn_blocking(move || {
            find_cached_target_avatar(&dir_check, target_id, &ver_check).is_some()
        })
        .await
        .unwrap_or(false);
        if has_cached {
            let mut response = Response::new(Body::empty());
            *response.status_mut() = StatusCode::NOT_MODIFIED;
            let headers_mut = response.headers_mut();
            headers_mut.insert(
                "cache-control",
                HeaderValue::from_static("private, max-age=31536000, immutable"),
            );
            if let Ok(value) = HeaderValue::from_str(&etag) {
                headers_mut.insert("etag", value);
            }
            headers_mut.insert(
                "x-content-type-options",
                HeaderValue::from_static("nosniff"),
            );
            return response;
        }
    }

    let fetched = state
        .avatars
        .get_target_avatar(&data_dir, target_id, &version, &state.repo)
        .await;
    let Some((raw, mime)) = fetched else {
        return no_store_404();
    };
    let mut response = Response::new(Body::from(raw));
    *response.status_mut() = StatusCode::OK;
    let headers_mut = response.headers_mut();
    headers_mut.insert(
        "cache-control",
        HeaderValue::from_static("private, max-age=31536000, immutable"),
    );
    if let Ok(value) = HeaderValue::from_str(&etag) {
        headers_mut.insert("etag", value);
    }
    headers_mut.insert(
        "x-content-type-options",
        HeaderValue::from_static("nosniff"),
    );
    if let Ok(value) = HeaderValue::from_str(mime) {
        headers_mut.insert("content-type", value);
    }
    response
}

pub async fn create_target(
    State(state): State<AppState>,
    Json(payload): Json<TargetCreateRequest>,
) -> AppResult<Json<Value>> {
    if payload.init_baseline {
        validate_baseline_pages(&payload.baseline_pages)?;
    }
    let norm_site = normalize_site(&payload.site);
    let mut raw_type = payload.target_type.trim().to_lowercase();
    if raw_type.is_empty() {
        raw_type = "auto".to_owned();
    }
    if norm_site == "xhamster" && raw_type == "user" {
        raw_type = "users".to_owned();
    }
    let valid_types = if norm_site == "xhamster" {
        &VALID_XH_TYPES[..]
    } else {
        &VALID_PH_TYPES[..]
    };
    if !valid_types.contains(&raw_type.as_str()) {
        return Err(AppError::BadRequest(format!(
            "不支持的目标类型: {raw_type}"
        )));
    }

    let is_self_collection =
        raw_type == "liked" || (norm_site == "xhamster" && raw_type == "favorites");
    let mut uname = if is_self_collection {
        "_currentUser_".to_owned()
    } else {
        payload.username.trim().to_owned()
    };
    if !is_self_collection {
        if uname.is_empty() {
            return Err(AppError::BadRequest("请输入用户名".to_owned()));
        }
        validate_target_username(&uname)?;
    }

    let mut resolved_display_name = payload.display_name.trim().to_owned();
    let mut resolved_avatar_url = String::new();
    let mut resolved_type = raw_type;
    if resolved_type == "auto" {
        let settings = state.repo.get_settings().await?;
        let probe = probe_target(&state, &norm_site, &uname, &settings, 2).await;
        if norm_site == "xhamster" {
            if let Some(detected_type) = probe.detected_type {
                resolved_type = detected_type;
                if let Some(detected_user) = probe.username
                    && !detected_user.trim().is_empty()
                {
                    uname = detected_user;
                }
                if !probe.display_name.is_empty() && resolved_display_name.is_empty() {
                    resolved_display_name = probe.display_name;
                }
                if !probe.avatar_url.is_empty() {
                    resolved_avatar_url = probe.avatar_url;
                }
            } else {
                resolved_type = "creator".to_owned();
            }
        } else {
            if probe.detected_type.as_deref() == Some("channel") {
                return Err(AppError::BadRequest(format!(
                    "目标 '{uname}' 是 Channel，暂不支持"
                )));
            }
            resolved_type = probe.detected_type.unwrap_or_else(|| "model".to_owned());
        }
    }
    let display_name = if !resolved_display_name.is_empty() {
        resolved_display_name
    } else if norm_site == "xhamster" && resolved_type == "favorites" {
        "xHamster Favorites".to_owned()
    } else {
        String::new()
    };

    let spec = TargetUpsert {
        username: uname,
        target_type: resolved_type,
        enabled: payload.enabled,
        preferred_quality: payload.preferred_quality,
        avatar_url: resolved_avatar_url,
        display_name,
        site: norm_site,
        init_baseline: payload.init_baseline,
    };
    let (target, baseline_job) = state
        .tasks
        .enqueue_target_with_baseline(&spec, &payload.baseline_pages)
        .await?;
    state.events.broadcast("targets_changed", json!({}));
    state.events.broadcast("overview_changed", json!({}));
    Ok(Json(json!({
        "target": target_json(&target),
        "baseline_job": baseline_job,
    })))
}

pub async fn batch_create_targets(
    State(state): State<AppState>,
    Json(payload): Json<TargetBatchCreateRequest>,
) -> AppResult<Json<Value>> {
    if payload.init_baseline {
        validate_baseline_pages(&payload.baseline_pages)?;
    }
    for item in &payload.items {
        let item_site = normalize_site(&item.site);
        let raw_type = if item.target_type.is_empty() {
            if item_site == "xhamster" {
                "creator".to_owned()
            } else {
                "model".to_owned()
            }
        } else {
            item.target_type.trim().to_lowercase()
        };
        let uname = item.username.trim();
        let is_self = raw_type == "liked" || (item_site == "xhamster" && raw_type == "favorites");
        if !is_self {
            validate_target_username(uname)?;
        }
    }

    let needs_ph_auto = payload.items.iter().any(|item| {
        normalize_site(&item.site) == "pornhub"
            && item.target_type.trim().to_lowercase() == "auto"
            && !item.username.trim().is_empty()
    });
    let needs_xh_auto = payload.items.iter().any(|item| {
        normalize_site(&item.site) == "xhamster"
            && item.target_type.trim().to_lowercase() == "auto"
            && !item.username.trim().is_empty()
    });
    let mut resolved_types: HashMap<(String, String), (String, String, String, String)> =
        HashMap::new();
    if needs_ph_auto || needs_xh_auto {
        let settings = state.repo.get_settings().await?;
        let mode = effective_probe_mode(&state);
        match mode {
            TargetProbeMode::Auto | TargetProbeMode::Fallback => {}
            TargetProbeMode::Hook(hook) => {
                let mut seen: HashSet<(String, String)> = HashSet::new();
                for item in &payload.items {
                    let item_site = normalize_site(&item.site);
                    if item.target_type.trim().to_lowercase() != "auto" {
                        continue;
                    }
                    let uname = item.username.trim();
                    if uname.is_empty() {
                        continue;
                    }
                    let key = uname.to_lowercase();
                    if !seen.insert((item_site.clone(), key.clone())) {
                        continue;
                    }
                    let cookie = if item_site == "xhamster" {
                        settings.xh_cookie.clone()
                    } else {
                        settings.ph_cookie.clone()
                    };
                    let probe = hook(
                        item_site.clone(),
                        uname.to_owned(),
                        settings.normalized_proxy(),
                        cookie,
                    )
                    .await;
                    if item_site == "xhamster" {
                        let resolved = if let Some(detected_type) = probe.detected_type {
                            (
                                detected_type,
                                probe.username.unwrap_or_else(|| uname.to_owned()),
                                probe.display_name,
                                probe.avatar_url,
                            )
                        } else {
                            (
                                "creator".to_owned(),
                                uname.to_owned(),
                                String::new(),
                                String::new(),
                            )
                        };
                        resolved_types.insert((item_site, key), resolved);
                    } else {
                        resolved_types.insert(
                            (item_site, key),
                            (
                                probe.detected_type.unwrap_or_else(|| "model".to_owned()),
                                uname.to_owned(),
                                String::new(),
                                String::new(),
                            ),
                        );
                    }
                }
            }
            TargetProbeMode::Real => {
                let probe_timeout = settings.request_timeout.min(10.0);
                if needs_ph_auto
                    && let Some(ctx) =
                        build_probe_context(&state, &settings, "pornhub", 3, probe_timeout)
                {
                    let mut seen_auto: HashSet<String> = HashSet::new();
                    for item in &payload.items {
                        if normalize_site(&item.site) != "pornhub" {
                            continue;
                        }
                        if item.target_type.trim().to_lowercase() != "auto" {
                            continue;
                        }
                        let uname = item.username.trim();
                        let key = uname.to_lowercase();
                        if uname.is_empty() || !seen_auto.insert(key.clone()) {
                            continue;
                        }
                        let detected = resolve_target_type(&ctx, uname, None, probe_timeout).await;
                        resolved_types.insert(
                            ("pornhub".to_owned(), key),
                            (
                                detected.unwrap_or_else(|| "model".to_owned()),
                                uname.to_owned(),
                                String::new(),
                                String::new(),
                            ),
                        );
                    }
                }
                if needs_xh_auto
                    && let Some(ctx) =
                        build_probe_context(&state, &settings, "xhamster", 3, probe_timeout)
                {
                    let mut seen_auto: HashSet<String> = HashSet::new();
                    for item in &payload.items {
                        if normalize_site(&item.site) != "xhamster" {
                            continue;
                        }
                        if item.target_type.trim().to_lowercase() != "auto" {
                            continue;
                        }
                        let uname = item.username.trim();
                        let key = uname.to_lowercase();
                        if uname.is_empty() || !seen_auto.insert(key.clone()) {
                            continue;
                        }
                        let detected = resolve_xhamster_target_with_profile(
                            &ctx,
                            uname,
                            None,
                            probe_timeout,
                            None,
                        )
                        .await;
                        let resolved = detected.unwrap_or_else(|| {
                            (
                                "creator".to_owned(),
                                uname.to_owned(),
                                String::new(),
                                String::new(),
                            )
                        });
                        resolved_types.insert(("xhamster".to_owned(), key), resolved);
                    }
                }
            }
        }
    }

    // Resolve every item first so auto-probed identities participate in the
    // same canonical deduplication as explicitly typed entries.
    let mut prepared: Vec<PreparedBatchTarget> = Vec::new();
    let mut seen_identities: HashSet<(String, String, String)> = HashSet::new();
    let mut skipped_channels: Vec<String> = Vec::new();
    for item in &payload.items {
        let item_site = normalize_site(&item.site);
        let raw_type = if item.target_type.is_empty() {
            if item_site == "xhamster" {
                "creator".to_owned()
            } else {
                "model".to_owned()
            }
        } else {
            item.target_type.trim().to_lowercase()
        };
        let mut uname = item.username.trim().to_owned();
        let mut resolved_dn = String::new();
        let mut resolved_av = String::new();
        let utype = if raw_type == "auto" {
            if let Some((resolved_type, resolved_username, display_name, avatar_url)) =
                resolved_types.get(&(item_site.clone(), uname.to_lowercase()))
            {
                uname = resolved_username.clone();
                resolved_dn = display_name.clone();
                resolved_av = avatar_url.clone();
                resolved_type.clone()
            } else if item_site == "xhamster" {
                "creator".to_owned()
            } else {
                "model".to_owned()
            }
        } else {
            raw_type
        };
        let utype = if item_site == "xhamster" {
            let mut normalized = if utype == "user" {
                "users".to_owned()
            } else {
                utype
            };
            if !matches!(
                normalized.as_str(),
                "creator" | "pornstar" | "users" | "channel" | "favorites"
            ) {
                normalized = "creator".to_owned();
            }
            if normalized == "favorites" {
                uname = "_currentUser_".to_owned();
            } else if uname.is_empty() {
                continue;
            }
            normalized
        } else {
            if utype == "channel" {
                if !uname.is_empty() {
                    skipped_channels.push(uname);
                }
                continue;
            }
            if matches!(utype.as_str(), "user" | "users") {
                continue;
            }
            let normalized =
                if matches!(utype.as_str(), "model" | "pornstar" | "favorites" | "liked") {
                    utype
                } else {
                    "model".to_owned()
                };
            if normalized == "liked" {
                uname = "_currentUser_".to_owned();
            } else if uname.is_empty() {
                continue;
            }
            normalized
        };

        // Canonical dedup: equivalent identities (case/whitespace aliases,
        // PornHub model/pornstar, xHamster creator/pornstar, self collections)
        // collapse to one target. The first occurrence keeps its explicit
        // fields and input order.
        let identity = (
            item_site.clone(),
            uname.trim().to_lowercase(),
            canonical_identity_type(&item_site, &utype),
        );
        if !seen_identities.insert(identity) {
            continue;
        }
        let display_name = if item.display_name.trim().is_empty() {
            resolved_dn
        } else {
            item.display_name.trim().to_owned()
        };
        let avatar_url = if item.avatar_url.trim().is_empty() {
            resolved_av
        } else {
            item.avatar_url.trim().to_owned()
        };
        prepared.push(PreparedBatchTarget {
            site: item_site,
            username: uname,
            target_type: utype,
            display_name,
            avatar_url,
            preferred_quality: item.preferred_quality.clone(),
        });
    }

    let mut created: Vec<Map<String, Value>> = Vec::new();
    let mut existing_count = 0usize;
    let mut jobs: Vec<Value> = Vec::new();
    let mut queued_baseline_count = 0usize;
    let mut reused_baseline_count = 0usize;
    for item in prepared {
        let spec = TargetUpsert {
            username: item.username,
            target_type: item.target_type,
            enabled: true,
            preferred_quality: item.preferred_quality,
            avatar_url: item.avatar_url,
            display_name: item.display_name,
            site: item.site,
            init_baseline: payload.init_baseline,
        };
        let (mut target, baseline_job) = state
            .tasks
            .enqueue_target_with_baseline(&spec, &payload.baseline_pages)
            .await?;
        let was_created = target
            .remove(TARGET_META_CREATED)
            .and_then(|value| value.as_bool())
            .unwrap_or(false);
        let baseline_reused = target
            .remove(TARGET_META_BASELINE_REUSED)
            .and_then(|value| value.as_bool())
            .unwrap_or(false);
        if was_created {
            created.push(target);
        } else {
            existing_count += 1;
        }
        if let Some(job) = baseline_job {
            queued_baseline_count += 1;
            jobs.push(Value::Object(job));
        } else if baseline_reused {
            reused_baseline_count += 1;
        }
    }

    if !created.is_empty() || existing_count > 0 {
        state.events.broadcast("targets_changed", json!({}));
    }
    state.events.broadcast("overview_changed", json!({}));
    let targets: Vec<Value> = created.iter().map(target_json).collect();
    Ok(Json(json!({
        "created_count": created.len(),
        "existing_count": existing_count,
        "queued_baseline_count": queued_baseline_count,
        "reused_baseline_count": reused_baseline_count,
        "targets": targets,
        "baseline_jobs": jobs,
        "skipped_channels": skipped_channels,
    })))
}

pub async fn update_target(
    State(state): State<AppState>,
    Path(target_id): Path<i64>,
    Json(payload): Json<TargetUpdateRequest>,
) -> AppResult<Json<Value>> {
    let Some(existing) = state.repo.get_target(target_id).await? else {
        return Err(AppError::NotFound("目标不存在".to_owned()));
    };
    let existing_site = normalize_site(
        existing
            .get("site")
            .and_then(Value::as_str)
            .unwrap_or("pornhub"),
    );
    let existing_type = existing
        .get("target_type")
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim()
        .to_lowercase();
    let existing_username = existing
        .get("username")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_owned();
    let is_locked_collection =
        existing_type == "liked" || (existing_site == "xhamster" && existing_type == "favorites");

    let mut patch = Map::new();
    if let Some(enabled) = payload.enabled {
        patch.insert("enabled".to_owned(), Value::Bool(enabled));
    }
    if let Some(username) = &payload.username {
        patch.insert("username".to_owned(), Value::String(username.clone()));
    }
    if let Some(target_type) = &payload.target_type {
        patch.insert("target_type".to_owned(), Value::String(target_type.clone()));
    }
    if let Some(preferred_quality) = &payload.preferred_quality {
        patch.insert(
            "preferred_quality".to_owned(),
            Value::String(preferred_quality.clone()),
        );
    }
    if let Some(display_name) = &payload.display_name {
        patch.insert(
            "display_name".to_owned(),
            Value::String(display_name.clone()),
        );
    }

    if is_locked_collection {
        if let Some(Value::String(username)) = patch.get("username")
            && username.trim() != existing_username
        {
            return Err(AppError::BadRequest(
                "内置收藏/点赞目标不支持修改标识".to_owned(),
            ));
        }
        if let Some(Value::String(target_type)) = patch.get("target_type")
            && target_type.trim().to_lowercase() != existing_type
        {
            return Err(AppError::BadRequest(
                "内置收藏/点赞目标不支持修改类型".to_owned(),
            ));
        }
        patch.remove("username");
        patch.remove("target_type");
    } else {
        if let Some(Value::String(username)) = patch.get("username").cloned() {
            let uname = username.trim().to_owned();
            if uname.is_empty() {
                return Err(AppError::BadRequest("请输入用户名".to_owned()));
            }
            validate_target_username(&uname)?;
            patch.insert("username".to_owned(), Value::String(uname));
        }
        if let Some(Value::String(target_type)) = patch.get("target_type").cloned() {
            let mut normalized = target_type.trim().to_lowercase();
            let allowed: &[&str] = if existing_site == "xhamster" {
                if normalized == "user" {
                    normalized = "users".to_owned();
                }
                &["creator", "pornstar", "users", "channel"]
            } else {
                &["model", "pornstar", "favorites"]
            };
            if !allowed.contains(&normalized.as_str()) {
                return Err(AppError::BadRequest(format!(
                    "不支持的目标类型: {normalized}"
                )));
            }
            patch.insert("target_type".to_owned(), Value::String(normalized));
        }
    }

    let updated = state
        .repo
        .update_target(target_id, &patch)
        .await
        .map_err(|err| {
            if is_sqlite_integrity_error(&err) {
                AppError::Conflict("已存在相同用户名与类型的监控目标".to_owned())
            } else {
                AppError::Internal(err)
            }
        })?;
    let Some(updated) = updated else {
        return Err(AppError::NotFound("目标不存在".to_owned()));
    };
    if patch.contains_key("username")
        || patch.contains_key("target_type")
        || patch.contains_key("display_name")
    {
        state.events.broadcast("history_changed", json!({}));
    }
    state
        .events
        .broadcast("targets_changed", json!({"affects_history": false}));
    state.events.broadcast("overview_changed", json!({}));
    Ok(Json(json!({"target": target_json(&updated)})))
}

pub async fn delete_target(
    State(state): State<AppState>,
    Path(target_id): Path<i64>,
    RawQuery(raw_query): RawQuery,
) -> AppResult<Json<Value>> {
    let query = parse_query(raw_query.as_deref());
    let should_unsubscribe = query_get(&query, "unsubscribe").is_some_and(|raw| {
        matches!(
            raw.trim().to_lowercase().as_str(),
            "1" | "true" | "yes" | "on"
        )
    });
    let target_before_delete = if should_unsubscribe {
        let Some(target) = state.repo.get_target(target_id).await? else {
            return Err(AppError::NotFound("目标不存在".to_owned()));
        };
        Some(target)
    } else {
        None
    };

    let ok = state.repo.delete_target(target_id).await?;
    if !ok {
        return Err(AppError::NotFound("目标不存在".to_owned()));
    }
    let data_dir = state.env.resolved_data_dir();
    state
        .avatars
        .remove_target_avatar_files(&data_dir, target_id)
        .await;
    state.events.broadcast("history_changed", json!({}));
    state
        .events
        .broadcast("targets_changed", json!({"affects_history": false}));
    state.events.broadcast("overview_changed", json!({}));

    if let Some(target) = target_before_delete {
        let site = normalize_site(
            target
                .get("site")
                .and_then(Value::as_str)
                .unwrap_or("pornhub"),
        );
        let target_type = target
            .get("target_type")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim()
            .to_lowercase();
        let username = target
            .get("username")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim()
            .to_owned();
        let display_name = target
            .get("display_name")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim()
            .to_owned();
        let label = if !display_name.is_empty() {
            display_name
        } else {
            username.clone()
        };
        if !matches!(target_type.as_str(), "liked" | "favorites")
            && !username.is_empty()
            && username != "_currentUser_"
        {
            let settings = state.repo.get_settings().await?;
            let site_label = if site == "xhamster" {
                "xHamster"
            } else {
                "PornHub"
            };
            let unsub_outcome = match super::overview::execute_site_unsubscribe(
                &state,
                &settings,
                &site,
                &target_type,
                &username,
                "",
                &[],
            )
            .await
            {
                Ok(res) => res,
                Err(err) => crate::parsers::pornhub::target::SubscribeResult {
                    ok: false,
                    status: "failed".to_owned(),
                    message: settings.redact_diagnostic(&err.to_string()),
                    avatar_url: String::new(),
                    profile_path: String::new(),
                },
            };
            let clean_msg = settings.redact_diagnostic(&unsub_outcome.message);
            if unsub_outcome.ok {
                state.events.broadcast("subscriptions_changed", json!({}));
                state.events.emit_log(
                    "INFO",
                    &format!("[站内取消订阅] {site_label} {label}: {clean_msg}"),
                    None,
                );
            } else {
                state.events.emit_log(
                    "WARNING",
                    &format!("[站内取消订阅失败] {site_label} {label}: {clean_msg}"),
                    None,
                );
            }
            return Ok(Json(json!({
                "deleted": true,
                "unsubscribe": {
                    "ok": unsub_outcome.ok,
                    "status": unsub_outcome.status,
                    "message": clean_msg,
                },
            })));
        }
    }

    Ok(Json(json!({"deleted": true})))
}

pub async fn sync_baseline(
    State(state): State<AppState>,
    Path(target_id): Path<i64>,
    RawQuery(raw_query): RawQuery,
) -> AppResult<Json<Value>> {
    let query = parse_query(raw_query.as_deref());
    let pages = query_get(&query, "pages").unwrap_or("").to_owned();
    validate_baseline_pages(&pages)?;
    let Some(target) = state.repo.get_target(target_id).await? else {
        return Err(AppError::NotFound("目标不存在".to_owned()));
    };
    state
        .repo
        .mark_unchecked_target_baseline_pending(target_id)
        .await?;
    let job = enqueue_baseline_job(&state, &target, &pages).await?;
    Ok(Json(json!({"job": job})))
}

pub async fn run_update(State(state): State<AppState>, body: Bytes) -> AppResult<Json<Value>> {
    let payload: RunUpdateRequest = if body.iter().all(u8::is_ascii_whitespace) {
        RunUpdateRequest::default()
    } else {
        serde_json::from_slice(&body)
            .map_err(|err| AppError::UnprocessableEntity(format!("请求体格式错误: {err}")))?
    };
    let kind = if payload.auto_download {
        "auto_update"
    } else {
        "check_updates"
    };
    let label = if let Some(target_ids) = payload.target_ids.as_ref().filter(|ids| !ids.is_empty())
    {
        let mut target_names: Vec<String> = Vec::new();
        for &tid in target_ids {
            if let Some(target) = state.repo.get_target(tid).await? {
                let name = target
                    .get("display_name")
                    .and_then(Value::as_str)
                    .filter(|s| !s.is_empty())
                    .or_else(|| target.get("username").and_then(Value::as_str))
                    .unwrap_or("")
                    .to_owned();
                if !name.is_empty() {
                    target_names.push(name);
                }
            }
        }
        let target_label = if !target_names.is_empty() {
            let mut joined = target_names
                .iter()
                .take(2)
                .cloned()
                .collect::<Vec<_>>()
                .join(", ");
            if target_names.len() > 2 {
                joined.push_str(&format!(" 等 {} 个", target_names.len()));
            }
            joined
        } else {
            format!("{} 个目标", target_ids.len())
        };
        if payload.auto_download {
            format!("指定追更: {target_label}")
        } else {
            format!("指定检查更新: {target_label}")
        }
    } else if payload.auto_download {
        "全量自动追更".to_owned()
    } else {
        "全量检查更新".to_owned()
    };

    let mut params = Map::new();
    params.insert(
        "target_ids".to_owned(),
        match payload.target_ids {
            Some(ids) => Value::Array(ids.into_iter().map(Value::from).collect()),
            None => Value::Null,
        },
    );
    let job = state.enqueue_job(kind, &label, params, "manual").await?;
    Ok(Json(json!({"job": job})))
}
