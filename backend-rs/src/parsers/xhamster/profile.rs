//! xHamster target/profile resolution and one-shot first-page handoff.

use std::collections::HashMap;
use std::sync::Mutex;
use std::time::Instant;

use serde_json::{Map, Value};

use crate::parsers::client::{FetchOptions, PowFetchResult, TaskHttpContext};
use crate::parsers::pornhub::video::truthy_value_string;
use crate::parsers::util::url_path;
use crate::parsers::xhamster::list_scanner::extract_video_thumb_list_from_initials;
use crate::parsers::xhamster::url::{
    build_xhamster_list_url, build_xhamster_profile_url, parse_xhamster_target_from_url,
};
use crate::parsers::xhamster::video::{
    extract_profile_meta_from_initials, extract_xhamster_initials, normalize_thumb_url, xh_headers,
};

/// One-shot handoff between target detection and scanning in a single manual
/// job.
pub struct XhFirstPages {
    inner: Mutex<XhFirstPagesState>,
}

struct XhFirstPagesState {
    pages: HashMap<String, (Instant, PowFetchResult)>,
    bytes: usize,
}

impl Default for XhFirstPages {
    fn default() -> Self {
        Self::new()
    }
}

impl XhFirstPages {
    pub const MAX_BYTES: usize = 8 * 1024 * 1024;
    pub const MAX_AGE_SECONDS: f64 = 60.0;

    pub fn new() -> Self {
        Self {
            inner: Mutex::new(XhFirstPagesState {
                pages: HashMap::new(),
                bytes: 0,
            }),
        }
    }

    pub fn remember(&self, url: &str, response: PowFetchResult) {
        if response.status_code != 200 || response.final_url != url {
            return;
        }
        let mut state = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        if state.pages.contains_key(url) {
            return;
        }
        let size = response.text.len();
        if state.bytes + size <= Self::MAX_BYTES {
            state
                .pages
                .insert(url.to_owned(), (Instant::now(), response));
            state.bytes += size;
        }
    }

    pub fn take(&self, url: &str) -> Option<PowFetchResult> {
        let mut state = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let (saved_at, response) = state.pages.remove(url)?;
        state.bytes = state.bytes.saturating_sub(response.text.len());
        if saved_at.elapsed().as_secs_f64() < Self::MAX_AGE_SECONDS {
            Some(response)
        } else {
            None
        }
    }

    pub fn clear(&self) {
        let mut state = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        state.pages.clear();
        state.bytes = 0;
    }
}

fn extract_linked_creator_from_user_initials(
    initials: &Map<String, Value>,
) -> Option<(String, String, String, String, String)> {
    let section = initials
        .get("pornstarSectionComponent")
        .and_then(Value::as_object)?;
    let pornstar = section.get("pornstar").and_then(Value::as_object)?;
    let page_url = {
        let primary = truthy_value_string(pornstar.get("pageURL"));
        if !primary.trim().is_empty() {
            primary
        } else {
            truthy_value_string(pornstar.get("url"))
        }
    };
    let parsed = parse_xhamster_target_from_url(page_url.trim())?;
    if !matches!(parsed.0.as_str(), "creator" | "pornstar") || parsed.1.is_empty() {
        return None;
    }
    let display_name =
        html_escape::decode_html_entities(truthy_value_string(pornstar.get("name")).trim())
            .into_owned();
    let avatar_url = normalize_thumb_url(pornstar.get("imageUserAvatarUrl"));
    let avatar_url = if avatar_url.is_empty() {
        normalize_thumb_url(pornstar.get("imageThumbUrl"))
    } else {
        avatar_url
    };
    let avatar_url = if avatar_url.is_empty() {
        normalize_thumb_url(pornstar.get("thumbUrl"))
    } else {
        avatar_url
    };
    let avatar_url = if avatar_url.is_empty() {
        normalize_thumb_url(pornstar.get("logoThumbUrl"))
    } else {
        avatar_url
    };
    Some((
        parsed.0.clone(),
        parsed.1.clone(),
        build_xhamster_list_url(Some(&parsed.1), &parsed.0, 1),
        display_name,
        avatar_url,
    ))
}

pub async fn resolve_xhamster_linked_creator_with_profile(
    ctx: &TaskHttpContext,
    username: &str,
    timeout: f64,
) -> Option<(String, String, String, String, String)> {
    let norm_user = username.trim();
    if norm_user.is_empty() || norm_user == "_currentUser_" {
        return None;
    }
    let profile_url = build_xhamster_profile_url(Some(norm_user), "users");
    let options = FetchOptions::get()
        .headers(xh_headers(""))
        .timeout_secs(timeout.max(5.0))
        .max_retries(1)
        .log_label(format!("查询 xHamster 关联创作者 {norm_user}"));
    let response = ctx.fetch_with_pow(&profile_url, options).await.ok()?;
    if response.status_code >= 400 {
        return None;
    }
    let initials = extract_xhamster_initials(&response.text)?;
    extract_linked_creator_from_user_initials(&initials)
}

pub async fn resolve_xhamster_linked_creator(
    ctx: &TaskHttpContext,
    username: &str,
    timeout: f64,
) -> Option<(String, String, String)> {
    let detailed = resolve_xhamster_linked_creator_with_profile(ctx, username, timeout).await?;
    Some((detailed.0, detailed.1, detailed.2))
}

pub async fn resolve_xhamster_target_with_profile(
    ctx: &TaskHttpContext,
    username: &str,
    hinted_type: Option<&str>,
    timeout: f64,
    first_pages: Option<&XhFirstPages>,
) -> Option<(String, String, String, String)> {
    let norm_user = username.trim();
    if norm_user.is_empty() || norm_user == "_currentUser_" {
        return None;
    }
    let mut ordered: Vec<String> = Vec::new();
    let hint = hinted_type.unwrap_or("").trim().to_lowercase();
    if matches!(hint.as_str(), "creator" | "pornstar" | "channel" | "users") {
        ordered.push(hint);
    }
    for candidate in ["creator", "pornstar", "channel", "users"] {
        if !ordered.iter().any(|item| item == candidate) {
            ordered.push(candidate.to_owned());
        }
    }
    for candidate in ordered {
        if ctx.is_cancelled() {
            return None;
        }
        let url = build_xhamster_list_url(Some(norm_user), &candidate, 1);
        let options = FetchOptions::get()
            .headers(xh_headers(""))
            .timeout_secs(timeout.max(5.0))
            .max_retries(1)
            .log_label(format!("识别 xHamster 目标 {norm_user}"));
        let response = match ctx.fetch_with_pow(&url, options).await {
            Ok(response) => response,
            Err(_) => continue,
        };
        if response.status_code >= 400 {
            continue;
        }
        let final_path = url_path(&response.final_url)
            .trim_matches('/')
            .to_lowercase();
        if candidate == "users"
            && (final_path.starts_with("users/profiles/")
                || !format!("/{final_path}").contains("/videos"))
        {
            continue;
        }
        let Some((det_type, det_user_raw)) = parse_xhamster_target_from_url(&response.final_url)
        else {
            continue;
        };
        if !matches!(
            det_type.as_str(),
            "creator" | "pornstar" | "users" | "channel"
        ) {
            continue;
        }
        let det_user = if det_user_raw.is_empty() {
            norm_user.to_owned()
        } else {
            det_user_raw
        };
        let initials = extract_xhamster_initials(&response.text).unwrap_or_default();
        let (avatar_url, display_name) =
            extract_profile_meta_from_initials(&initials, Some(&det_type));
        if det_type == "users" {
            if let Some(linked) =
                resolve_xhamster_linked_creator_with_profile(ctx, &det_user, timeout).await
            {
                let final_display = if linked.3.is_empty() {
                    display_name
                } else {
                    linked.3
                };
                let final_avatar = if linked.4.is_empty() {
                    avatar_url
                } else {
                    linked.4
                };
                return Some((linked.0, linked.1, final_display, final_avatar));
            }
        }
        if let Some(first_pages) = first_pages {
            if det_type == candidate && det_user == norm_user && !initials.is_empty() {
                let (thumbs, _) =
                    extract_video_thumb_list_from_initials(&initials, Some(&det_type), false);
                if !thumbs.is_empty() {
                    first_pages.remember(&url, response.clone());
                }
            }
        }
        return Some((det_type, det_user, display_name, avatar_url));
    }
    None
}

pub async fn resolve_xhamster_target(
    ctx: &TaskHttpContext,
    username: &str,
    hinted_type: Option<&str>,
    timeout: f64,
) -> Option<(String, String)> {
    let resolved =
        resolve_xhamster_target_with_profile(ctx, username, hinted_type, timeout, None).await?;
    Some((resolved.0, resolved.1))
}

pub async fn resolve_xhamster_target_type(
    ctx: &TaskHttpContext,
    username: &str,
    hinted_type: Option<&str>,
    timeout: f64,
) -> Option<String> {
    resolve_xhamster_target(ctx, username, hinted_type, timeout)
        .await
        .map(|(target_type, _)| target_type)
}
