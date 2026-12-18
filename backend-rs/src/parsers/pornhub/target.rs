//! Target type resolution via redirect, creator subscription, and account
//! subscription parser.
//!
//! Semantic port of `backend/app/parsers/target.py`.

use std::collections::BTreeSet;
use std::ops::Deref;
use std::sync::LazyLock;

use regex::Regex;
use scraper::ElementRef;
use serde_json::Value;
use thiserror::Error;

use crate::config::SelectorSettings;
use crate::parsers::client::{FetchOptions, TaskHttpContext, TaskHttpError};
use crate::parsers::html::{element_text, parse_document, select_many, select_one};
use crate::parsers::urls::is_cookie_origin;
use crate::parsers::util::{quote, raw_path_parts, url_path, urljoin};

pub const PH_ORIGIN: &str = "https://www.pornhub.com";

static SUBSCRIBE_TAG_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r#"(?i)<(?:button|a)\b[^>]*\bdata-subscribe-url\s*=\s*["']([^"']+)["'][^>]*>"#)
        .expect("subscribe tag regex")
});
static HTML_ATTR_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r#"(?i)\b(data-(?:subscribe-url|subscribed|login|id))\s*=\s*["']([^"']*)["']"#)
        .expect("html attr regex")
});

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SubscribeAction {
    pub subscribe_url: String,
    pub already_subscribed: bool,
    pub login_required: bool,
    pub creator_id: String,
    pub site: String,
    pub entity_model: String,
    pub entity_id: i64,
}

impl Default for SubscribeAction {
    fn default() -> Self {
        Self {
            subscribe_url: String::new(),
            already_subscribed: false,
            login_required: false,
            creator_id: String::new(),
            site: "pornhub".to_owned(),
            entity_model: String::new(),
            entity_id: 0,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SubscribeResult {
    pub ok: bool,
    pub status: String,
    pub message: String,
    pub avatar_url: String,
    pub profile_path: String,
}

impl SubscribeResult {
    fn new(ok: bool, status: &str, message: impl Into<String>) -> Self {
        Self {
            ok,
            status: status.to_owned(),
            message: message.into(),
            avatar_url: String::new(),
            profile_path: String::new(),
        }
    }
}

/// A list with an optional partial-result warning (mirrors Python's
/// `SubscriptionList`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SubscriptionList<T> {
    pub items: Vec<T>,
    pub warning: String,
}

impl<T> Default for SubscriptionList<T> {
    fn default() -> Self {
        Self {
            items: Vec::new(),
            warning: String::new(),
        }
    }
}

impl<T> Deref for SubscriptionList<T> {
    type Target = [T];

    fn deref(&self) -> &Self::Target {
        &self.items
    }
}

impl<T> IntoIterator for SubscriptionList<T> {
    type Item = T;
    type IntoIter = std::vec::IntoIter<T>;

    fn into_iter(self) -> Self::IntoIter {
        self.items.into_iter()
    }
}

#[derive(Debug, Clone, Error, PartialEq, Eq)]
#[error("{0}")]
pub struct SubscriptionFetchError(pub String);

/// Extract PornHub subscribe button metadata from profile, list, or video HTML
/// without full DOM parsing.
pub fn extract_subscribe_action(html: &str) -> Option<SubscribeAction> {
    if html.is_empty() || !html.to_lowercase().contains("data-subscribe-url") {
        return None;
    }
    for capture in SUBSCRIBE_TAG_RE.captures_iter(html) {
        let tag_html = capture.get(0)?.as_str();
        let mut attrs = std::collections::BTreeMap::new();
        for attr_match in HTML_ATTR_RE.captures_iter(tag_html) {
            let key = attr_match[1].to_lowercase();
            let raw_value = attr_match.get(2).map(|m| m.as_str()).unwrap_or("");
            let value = html_escape::decode_html_entities(raw_value)
                .trim()
                .to_owned();
            attrs.insert(key, value);
        }
        let sub_url = attrs.get("data-subscribe-url").cloned().unwrap_or_default();
        if sub_url.is_empty() || !sub_url.contains("subscribe_add_json") {
            continue;
        }
        return Some(SubscribeAction {
            subscribe_url: sub_url,
            already_subscribed: attrs.get("data-subscribed").map(String::as_str) == Some("1"),
            login_required: attrs.get("data-login").map(String::as_str) == Some("1"),
            creator_id: attrs.get("data-id").cloned().unwrap_or_default(),
            ..SubscribeAction::default()
        });
    }
    None
}

fn is_pornhub_url(url: &str) -> bool {
    is_cookie_origin(url, "pornhub")
}

fn truthy_scalar_string(value: Option<&Value>) -> String {
    match value {
        None | Some(Value::Null) => String::new(),
        Some(Value::Bool(false)) => String::new(),
        Some(Value::Bool(true)) => "True".to_owned(),
        Some(Value::Number(number)) => {
            if number.as_f64().is_some_and(|n| n == 0.0) {
                String::new()
            } else {
                number.to_string()
            }
        }
        Some(Value::String(text)) => text.clone(),
        Some(other) => other.to_string(),
    }
}

/// Invoke the site's JSON subscribe endpoint using the task's authenticated
/// HTTP context.
pub async fn perform_subscribe(
    ctx: &TaskHttpContext,
    action: Option<&SubscribeAction>,
    referer_url: &str,
    label: &str,
    timeout: f64,
) -> SubscribeResult {
    if let Some(action) = action {
        if action.site == "xhamster" {
            return crate::parsers::xhamster::subscriptions::subscribe_xhamster_from_action(
                ctx,
                Some(action),
                referer_url,
                label,
                timeout,
            )
            .await;
        }
    }
    let Some(action) = action else {
        return SubscribeResult::new(false, "not_found", "页面未找到订阅按钮");
    };
    if action.subscribe_url.is_empty() {
        return SubscribeResult::new(false, "not_found", "页面未找到订阅按钮");
    }
    if action.already_subscribed {
        return SubscribeResult::new(true, "already_subscribed", "已订阅");
    }
    if action.login_required {
        return SubscribeResult::new(false, "login_required", "Cookie 未登录或已失效");
    }

    let full_url = urljoin(PH_ORIGIN, &action.subscribe_url);
    if !is_pornhub_url(&full_url) {
        return SubscribeResult::new(false, "failed", "订阅接口地址不受信任");
    }

    let mut headers = std::collections::BTreeMap::new();
    headers.insert("X-Requested-With".to_owned(), "XMLHttpRequest".to_owned());
    headers.insert("Origin".to_owned(), PH_ORIGIN.to_owned());
    headers.insert(
        "Referer".to_owned(),
        if referer_url.is_empty() {
            format!("{PH_ORIGIN}/")
        } else {
            referer_url.to_owned()
        },
    );
    headers.insert(
        "Accept".to_owned(),
        "application/json, text/javascript, */*; q=0.01".to_owned(),
    );
    let label_text = if !label.is_empty() {
        label.to_owned()
    } else if !action.creator_id.is_empty() {
        action.creator_id.clone()
    } else {
        "博主".to_owned()
    };
    let options = FetchOptions::post()
        .headers(headers)
        .timeout_secs(timeout.max(5.0))
        .max_retries(1)
        .log_label(format!("订阅 {label_text}"));
    let result = ctx.fetch_with_pow(&full_url, options).await;
    let response = match result {
        Ok(response) => response,
        Err(TaskHttpError::Cancelled) => {
            return SubscribeResult::new(false, "failed", "操作已取消");
        }
        Err(err) => {
            return SubscribeResult::new(
                false,
                "failed",
                if err.message().is_empty() {
                    "订阅请求失败".to_owned()
                } else {
                    err.message()
                },
            );
        }
    };
    if !response.final_url.is_empty() && !is_pornhub_url(&response.final_url) {
        return SubscribeResult::new(false, "failed", "订阅接口地址不受信任");
    }
    if response.status_code >= 400 {
        return SubscribeResult::new(false, "failed", format!("HTTP {}", response.status_code));
    }
    let payload: Value = match serde_json::from_str(&response.text) {
        Ok(value) => value,
        Err(_) => {
            return SubscribeResult::new(false, "failed", "订阅响应不是有效 JSON");
        }
    };
    let Some(payload_map) = payload.as_object() else {
        return SubscribeResult::new(false, "failed", "订阅响应格式异常");
    };
    let raw_success = payload_map.get("success");
    let passed = match raw_success {
        Some(Value::Bool(true)) => true,
        Some(Value::Bool(false)) | None | Some(Value::Null) => false,
        Some(Value::Number(number)) => {
            let text = number.to_string();
            matches!(text.to_uppercase().as_str(), "PASS" | "TRUE" | "1" | "OK")
        }
        Some(Value::String(text)) => matches!(
            text.trim().to_uppercase().as_str(),
            "PASS" | "TRUE" | "1" | "OK"
        ),
        Some(_) => false,
    };
    let message = truthy_scalar_string(payload_map.get("message"))
        .trim()
        .to_owned();
    let user_info = payload_map
        .get("user")
        .and_then(Value::as_object)
        .cloned()
        .unwrap_or_default();
    let mut avatar_url = truthy_scalar_string(user_info.get("avatar"))
        .trim()
        .to_owned();
    if !avatar_url.is_empty()
        && !avatar_url.starts_with("http://")
        && !avatar_url.starts_with("https://")
    {
        avatar_url = urljoin(PH_ORIGIN, &avatar_url);
    }
    if avatar_url.contains("/pics/users/default/") {
        avatar_url.clear();
    }
    let profile_path = truthy_scalar_string(user_info.get("profile"))
        .trim()
        .to_owned();

    if passed {
        let mut result = SubscribeResult::new(
            true,
            "subscribed",
            if message.is_empty() {
                "Subscription added.".to_owned()
            } else {
                message
            },
        );
        result.avatar_url = avatar_url;
        result.profile_path = profile_path;
        return result;
    }
    SubscribeResult::new(
        false,
        "failed",
        if message.is_empty() {
            "订阅未成功".to_owned()
        } else {
            message
        },
    )
}

/// Alias used by callers that prefer the imperative name.
pub async fn subscribe_from_action(
    ctx: &TaskHttpContext,
    action: Option<&SubscribeAction>,
    referer_url: &str,
    label: &str,
    timeout: f64,
) -> SubscribeResult {
    perform_subscribe(ctx, action, referer_url, label, timeout).await
}

pub fn parse_target_type_from_url(final_url: &str) -> Option<String> {
    let path = url_path(final_url).trim().to_lowercase();
    if path.is_empty() {
        return None;
    }
    if path.starts_with("/pornstar/") {
        return Some("pornstar".to_owned());
    }
    if path.starts_with("/model/") {
        return Some("model".to_owned());
    }
    if path.starts_with("/users/") || path.starts_with("/user/") {
        return Some("users".to_owned());
    }
    if path.starts_with("/channels/") {
        return Some("channel".to_owned());
    }
    None
}

pub async fn resolve_target_type(
    ctx: &TaskHttpContext,
    username: &str,
    hinted_type: Option<&str>,
    timeout: f64,
) -> Option<String> {
    let norm_user = username.trim();
    if norm_user.is_empty() || norm_user == "_currentUser_" {
        return None;
    }
    let quoted = quote(norm_user, "");
    let mut ordered: Vec<String> = Vec::new();
    let hint = hinted_type.unwrap_or("").trim().to_lowercase();
    if matches!(hint.as_str(), "model" | "pornstar") {
        ordered.push(hint);
    }
    for candidate in ["model", "pornstar"] {
        if !ordered.iter().any(|item| item == candidate) {
            ordered.push(candidate.to_owned());
        }
    }
    for candidate in ordered {
        if ctx.is_cancelled() {
            return None;
        }
        let url = format!("{PH_ORIGIN}/{candidate}/{quoted}");
        let options = FetchOptions::get()
            .timeout_secs(timeout.max(5.0))
            .max_retries(1)
            .log_label(format!("识别目标 {norm_user}"));
        let response = match ctx.fetch_with_pow(&url, options).await {
            Ok(response) => response,
            Err(_) => continue,
        };
        if response.status_code >= 400 {
            continue;
        }
        if let Some(detected) = parse_target_type_from_url(&response.final_url) {
            if matches!(detected.as_str(), "model" | "pornstar" | "channel") {
                return Some(detected);
            }
        }
    }
    None
}

fn subscription_url_parts(href: &str) -> Vec<String> {
    raw_path_parts(href)
}

fn resolve_avatar_url(base_url: &str, raw: &str) -> String {
    let joined = urljoin(base_url, raw.trim());
    if let Ok(parsed) = url::Url::parse(&joined) {
        if matches!(parsed.scheme(), "http" | "https") {
            return joined;
        }
    }
    String::new()
}

/// Fetch subscriptions as `(target_type, username, display_name, avatar_url)`.
pub async fn fetch_subscriptions(
    ctx: &TaskHttpContext,
    username: &str,
    selectors: &SelectorSettings,
    timeout: f64,
) -> Result<SubscriptionList<(String, String, String, String)>, SubscriptionFetchError> {
    let subs_url = format!(
        "{PH_ORIGIN}/users/{}/subscriptions",
        quote(&username.trim().to_lowercase(), "")
    );
    let mut page_num: i64 = 1;
    let mut results: SubscriptionList<(String, String, String, String)> =
        SubscriptionList::default();
    let mut seen_profiles: BTreeSet<(String, String)> = BTreeSet::new();
    let main_sels = selectors.split_list("subs_page_main_container");
    let link_sels = selectors.split_list("subs_page_user_link_in_container");
    let mut no_cache_headers = std::collections::BTreeMap::new();
    no_cache_headers.insert("Cache-Control".to_owned(), "no-cache".to_owned());
    no_cache_headers.insert("Pragma".to_owned(), "no-cache".to_owned());

    fn incomplete(
        page: i64,
        message: String,
        warning: &mut String,
    ) -> Result<(), SubscriptionFetchError> {
        if page == 1 {
            return Err(SubscriptionFetchError(message));
        }
        *warning = message;
        Ok(())
    }

    while page_num <= 50 {
        if ctx.is_cancelled() {
            incomplete(
                page_num,
                "订阅列表获取已取消".to_owned(),
                &mut results.warning,
            )?;
            break;
        }
        let current_url = format!("{subs_url}?page={page_num}");
        let options = FetchOptions::get()
            .headers(no_cache_headers.clone())
            .timeout_secs(timeout.max(5.0))
            .log_label(format!("订阅第 {page_num} 页"));
        let response = match ctx.fetch_with_pow(&current_url, options).await {
            Ok(response) => response,
            Err(err) => {
                let message = if err.message().starts_with("网络错误") {
                    format!("订阅第 {page_num} 页连接中断或超时，请重试")
                } else {
                    format!("订阅第 {page_num} 页获取失败，请重试")
                };
                incomplete(page_num, message, &mut results.warning)?;
                break;
            }
        };
        if response.status_code == 404 && page_num > 1 {
            break;
        }
        if response.status_code >= 400 {
            let message = format!("订阅第 {page_num} 页获取失败，请重试");
            incomplete(page_num, message, &mut results.warning)?;
            break;
        }
        let final_path = if response.final_url.is_empty() {
            String::new()
        } else {
            url_path(&response.final_url).to_lowercase()
        };
        if !final_path.is_empty()
            && (final_path.contains("/login") || !final_path.contains("/subscriptions"))
        {
            let message = format!("订阅第 {page_num} 页重定向异常，请检查登录状态后重试");
            incomplete(page_num, message, &mut results.warning)?;
            break;
        }

        let document = parse_document(&response.text);
        let tree = document.root_element();
        let container = select_one(tree, &main_sels);
        let Some(container) = container else {
            let empty_selectors: Vec<String> = [
                "#profileContent",
                ".subscriptionsContainer",
                "#subscriptionsContainer",
                ".noSubscriptions",
                ".emptySubscriptions",
            ]
            .iter()
            .map(|selector| (*selector).to_owned())
            .collect();
            if select_one(tree, &empty_selectors).is_some() {
                break;
            }
            let message = format!("订阅第 {page_num} 页未识别到订阅列表，请重试");
            incomplete(page_num, message, &mut results.warning)?;
            break;
        };

        let mut found_on_page: Vec<(String, String, String, String)> = Vec::new();
        for link in select_many(container, &link_sels) {
            let href = link.attr("href").unwrap_or("").trim().to_owned();
            if href.is_empty() {
                continue;
            }
            let parts = subscription_url_parts(&href);
            if parts.len() != 2 {
                continue;
            }
            let mut utype = parts[0].to_lowercase();
            let uname = parts[1].clone();
            if utype == "channels" {
                utype = "channel".to_owned();
            }
            if !matches!(utype.as_str(), "model" | "pornstar" | "channel") {
                continue;
            }
            let profile_key = (utype.clone(), uname.to_lowercase());
            if seen_profiles.contains(&profile_key) {
                continue;
            }
            let mut avatar = select_one(link, &["img".to_owned()]);
            let mut parent: Option<ElementRef<'_>> = link.parent().and_then(ElementRef::wrap);
            for _ in 0..4 {
                if avatar.is_some() {
                    break;
                }
                let Some(parent_element) = parent else {
                    break;
                };
                let tag = parent_element.value().name();
                if tag == "li" || tag == "article" {
                    avatar = select_one(parent_element, &["img".to_owned()]);
                    break;
                }
                parent = parent_element.parent().and_then(ElementRef::wrap);
            }
            let mut display_name = String::new();
            let mut avatar_url = String::new();
            if let Some(avatar) = avatar {
                display_name = avatar.attr("alt").unwrap_or("").trim().to_owned();
                for attr in ["data-src", "data-original", "data-thumb_url", "src"] {
                    let candidate = resolve_avatar_url(&subs_url, avatar.attr(attr).unwrap_or(""));
                    if !candidate.is_empty()
                        && candidate != subs_url
                        && !candidate.contains("/users/default/")
                    {
                        avatar_url = candidate;
                        break;
                    }
                }
            }
            let lower_name = display_name.to_lowercase();
            if matches!(lower_name.as_str(), "avatar" | "profile picture") {
                display_name.clear();
            }
            if display_name.is_empty() {
                display_name = element_text(link).trim().to_owned();
            }
            seen_profiles.insert(profile_key);
            let final_name = if display_name.is_empty() {
                uname.clone()
            } else {
                display_name
            };
            found_on_page.push((utype, uname, final_name, avatar_url));
        }
        if found_on_page.is_empty() {
            break;
        }
        results.items.extend(found_on_page);
        page_num += 1;
    }
    if page_num > 50 {
        results.warning = "订阅列表达到 50 页上限，结果可能不完整".to_owned();
    }
    Ok(results)
}
