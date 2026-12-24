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
    Regex::new(
        r#"(?i)<(?:button|a)\b[^>]*\bdata-(?:un)?subscribe-url\s*=\s*["']([^"']+)["'][^>]*>"#,
    )
    .expect("subscribe tag regex")
});
static HTML_ATTR_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(
        r#"(?i)\b(data-(?:subscribe-url|unsubscribe-url|subscribed|login|id))\s*=\s*["']([^"']*)["']"#,
    )
    .expect("html attr regex")
});
static PH_SUB_TOKEN_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(
        r#"(?i)(?:subscribe_(?:remove|add)_json|user/block|api/v1/user/\d+/flag)\?[^"'<>]*\btoken=([A-Za-z0-9._~%\-]+)"#,
    )
    .expect("ph token regex")
});

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SubscribeAction {
    pub subscribe_url: String,
    pub unsubscribe_url: String,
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
            unsubscribe_url: String::new(),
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
    pub(crate) fn new(ok: bool, status: &str, message: impl Into<String>) -> Self {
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
        let unsub_url = attrs
            .get("data-unsubscribe-url")
            .filter(|url| url.contains("subscribe_remove_json"))
            .cloned()
            .unwrap_or_default();
        return Some(SubscribeAction {
            subscribe_url: sub_url,
            unsubscribe_url: unsub_url,
            already_subscribed: attrs.get("data-subscribed").map(String::as_str) == Some("1"),
            login_required: attrs.get("data-login").map(String::as_str) == Some("1"),
            creator_id: attrs.get("data-id").cloned().unwrap_or_default(),
            ..SubscribeAction::default()
        });
    }
    None
}

/// Extract PornHub unsubscribe button metadata from profile HTML.
pub fn extract_unsubscribe_action(html: &str) -> Option<SubscribeAction> {
    if html.is_empty() || !html.to_lowercase().contains("data-unsubscribe-url") {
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
        let unsub_url = attrs
            .get("data-unsubscribe-url")
            .cloned()
            .unwrap_or_default();
        if unsub_url.is_empty() || !unsub_url.contains("subscribe_remove_json") {
            continue;
        }
        let sub_url = attrs
            .get("data-subscribe-url")
            .filter(|url| url.contains("subscribe_add_json"))
            .cloned()
            .unwrap_or_default();
        return Some(SubscribeAction {
            subscribe_url: sub_url,
            unsubscribe_url: unsub_url,
            already_subscribed: attrs.get("data-subscribed").map(String::as_str) != Some("0"),
            login_required: attrs.get("data-login").map(String::as_str) == Some("1"),
            creator_id: attrs.get("data-id").cloned().unwrap_or_default(),
            ..SubscribeAction::default()
        });
    }
    None
}

fn extract_ph_csrf_token(html: &str) -> Option<String> {
    let captures = PH_SUB_TOKEN_RE.captures(html)?;
    let raw = captures.get(1)?.as_str();
    let decoded = html_escape::decode_html_entities(raw).trim().to_owned();
    (!decoded.is_empty()).then_some(decoded)
}

pub(crate) fn is_already_unsubscribed_message(lower_msg: &str) -> bool {
    matches!(
        lower_msg.trim().trim_end_matches(['.', '!', '。', '！']),
        "not subscribed"
            | "you are not subscribed"
            | "already unsubscribed"
            | "you are already unsubscribed"
            | "未订阅"
            | "已取消订阅"
    )
}

fn is_login_required_message(lower_msg: &str) -> bool {
    ["login", "log in", "sign in", "logged in", "未登录", "登录"]
        .iter()
        .any(|needle| lower_msg.contains(needle))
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
    if let Some(action) = action
        && action.site == "xhamster"
    {
        return crate::parsers::xhamster::subscriptions::subscribe_xhamster_from_action(
            ctx,
            Some(action),
            referer_url,
            label,
            timeout,
        )
        .await;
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

/// Invoke PornHub's JSON unsubscribe endpoint (`subscribe_remove_json`) or
/// delegate xHamster actions to the xHamster unsubscribe client.
pub async fn perform_unsubscribe(
    ctx: &TaskHttpContext,
    action: Option<&SubscribeAction>,
    referer_url: &str,
    label: &str,
    timeout: f64,
) -> SubscribeResult {
    if let Some(action) = action
        && action.site == "xhamster"
    {
        return crate::parsers::xhamster::subscriptions::unsubscribe_xhamster_from_action(
            ctx,
            Some(action),
            referer_url,
            label,
            timeout,
        )
        .await;
    }
    let Some(action) = action else {
        return SubscribeResult::new(false, "not_found", "页面未找到取消订阅按钮");
    };
    if action.unsubscribe_url.is_empty()
        || !action.unsubscribe_url.contains("subscribe_remove_json")
    {
        return SubscribeResult::new(false, "not_found", "页面未找到取消订阅按钮");
    }
    if action.login_required {
        return SubscribeResult::new(false, "login_required", "Cookie 未登录或已失效");
    }
    if !action.already_subscribed {
        return SubscribeResult::new(true, "already_unsubscribed", "当前未订阅");
    }

    let full_url = urljoin(PH_ORIGIN, &action.unsubscribe_url);
    if !is_pornhub_url(&full_url) {
        return SubscribeResult::new(false, "failed", "取消订阅接口地址不受信任");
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
        .log_label(format!("取消订阅 {label_text}"));
    let response = match ctx.fetch_with_pow(&full_url, options).await {
        Ok(response) => response,
        Err(TaskHttpError::Cancelled) => {
            return SubscribeResult::new(false, "failed", "操作已取消");
        }
        Err(err) => {
            return SubscribeResult::new(
                false,
                "failed",
                if err.message().is_empty() {
                    "取消订阅请求失败".to_owned()
                } else {
                    err.message()
                },
            );
        }
    };
    if !response.final_url.is_empty() && !is_pornhub_url(&response.final_url) {
        return SubscribeResult::new(false, "failed", "取消订阅接口地址不受信任");
    }
    if response.status_code == 401 || response.status_code == 403 {
        return SubscribeResult::new(false, "login_required", "Cookie 未登录或已失效");
    }
    if response.status_code >= 400 {
        return SubscribeResult::new(false, "failed", format!("HTTP {}", response.status_code));
    }
    let payload: Value = match serde_json::from_str(&response.text) {
        Ok(value) => value,
        Err(_) => {
            return SubscribeResult::new(false, "failed", "取消订阅响应不是有效 JSON");
        }
    };
    let Some(payload_map) = payload.as_object() else {
        return SubscribeResult::new(false, "failed", "取消订阅响应格式异常");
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
    let lower_msg = message.to_lowercase();
    if !truthy_scalar_string(payload_map.get("error")).is_empty()
        || payload_map.get("ok") == Some(&Value::Bool(false))
    {
        return SubscribeResult::new(false, "failed", "站点报告退订失败，请刷新后确认");
    }
    if passed {
        return SubscribeResult::new(
            true,
            "unsubscribed",
            if message.is_empty() {
                "Subscription removed.".to_owned()
            } else {
                message
            },
        );
    }
    if raw_success.is_none() && is_already_unsubscribed_message(&lower_msg) {
        return SubscribeResult::new(
            true,
            "already_unsubscribed",
            if message.is_empty() {
                "当前未订阅".to_owned()
            } else {
                message
            },
        );
    }
    if is_login_required_message(&lower_msg) {
        return SubscribeResult::new(
            false,
            "login_required",
            if message.is_empty() {
                "Cookie 未登录或已失效".to_owned()
            } else {
                message
            },
        );
    }
    SubscribeResult::new(
        false,
        "failed",
        if message.is_empty() {
            "取消订阅未成功".to_owned()
        } else {
            message
        },
    )
}

fn find_ph_subscription_card_user_id(
    link: ElementRef<'_>,
    container_root: Option<ElementRef<'_>>,
) -> String {
    if let Some(uid) = link
        .attr("data-userid")
        .or_else(|| link.attr("data-user-id"))
        .map(str::trim)
        .filter(|value| !value.is_empty() && value.bytes().all(|b| b.is_ascii_digit()))
    {
        return uid.to_owned();
    }
    let mut parent = link.parent().and_then(ElementRef::wrap);
    for _ in 0..5 {
        let Some(el) = parent else {
            break;
        };
        if let Some(uid) = el
            .attr("data-userid")
            .or_else(|| el.attr("data-user-id"))
            .map(str::trim)
            .filter(|value| !value.is_empty() && value.bytes().all(|b| b.is_ascii_digit()))
        {
            return uid.to_owned();
        }
        let tag = el.value().name();
        if tag == "li" || tag == "article" {
            for candidate in select_many(
                el,
                &[
                    "[data-userid]".to_owned(),
                    "[data-user-id]".to_owned(),
                    "a.flagUserProfile".to_owned(),
                ],
            ) {
                if let Some(uid) = candidate
                    .attr("data-userid")
                    .or_else(|| candidate.attr("data-user-id"))
                    .map(str::trim)
                    .filter(|value| !value.is_empty() && value.bytes().all(|b| b.is_ascii_digit()))
                {
                    return uid.to_owned();
                }
            }
            break;
        }
        if container_root.is_some_and(|root| root.id() == el.id()) {
            break;
        }
        parent = el.parent().and_then(ElementRef::wrap);
    }
    String::new()
}

/// Resolve a PornHub creator/model/pornstar/channel and invoke its JSON
/// unsubscribe endpoint. Falls back to scanning the logged-in user's
/// `/users/{me}/subscriptions` page when the target profile returns 404.
pub async fn unsubscribe_pornhub_target(
    ctx: &TaskHttpContext,
    target_type: &str,
    username: &str,
    logged_in_username: &str,
    selectors: &SelectorSettings,
    timeout: f64,
) -> SubscribeResult {
    let norm_user = username.trim();
    let norm_type = target_type.trim().to_lowercase();
    if norm_user.is_empty()
        || norm_user == "_currentUser_"
        || matches!(norm_type.as_str(), "liked" | "favorites")
    {
        return SubscribeResult::new(false, "failed", "该目标类型不支持取消站内订阅");
    }
    if !ctx.has_base_cookies() || ctx.cookie_string(true).trim().is_empty() {
        return SubscribeResult::new(
            false,
            "login_required",
            "未配置 PornHub Cookie，无法取消订阅",
        );
    }

    let quoted = quote(norm_user, "");
    let mut profile_urls: Vec<String> = Vec::new();
    match norm_type.as_str() {
        "model" => {
            profile_urls.push(format!("{PH_ORIGIN}/model/{quoted}"));
            profile_urls.push(format!("{PH_ORIGIN}/pornstar/{quoted}"));
        }
        "pornstar" => {
            profile_urls.push(format!("{PH_ORIGIN}/pornstar/{quoted}"));
            profile_urls.push(format!("{PH_ORIGIN}/model/{quoted}"));
        }
        "channel" | "channels" => {
            profile_urls.push(format!("{PH_ORIGIN}/channels/{quoted}"));
        }
        "users" | "user" => {
            profile_urls.push(format!("{PH_ORIGIN}/users/{quoted}"));
        }
        _ => {
            profile_urls.push(format!("{PH_ORIGIN}/model/{quoted}"));
            profile_urls.push(format!("{PH_ORIGIN}/pornstar/{quoted}"));
        }
    }

    let mut no_cache_headers = std::collections::BTreeMap::new();
    no_cache_headers.insert("Cache-Control".to_owned(), "no-cache".to_owned());
    no_cache_headers.insert("Pragma".to_owned(), "no-cache".to_owned());

    let mut last_error = String::new();
    for url in &profile_urls {
        if ctx.is_cancelled() {
            return SubscribeResult::new(false, "failed", "操作已取消");
        }
        let options = FetchOptions::get()
            .headers(no_cache_headers.clone())
            .timeout_secs(timeout.max(5.0))
            .max_retries(1)
            .log_label(format!("获取 {norm_user} 取消订阅入口"));
        let response = match ctx.fetch_with_pow(url, options).await {
            Ok(resp) => resp,
            Err(TaskHttpError::Cancelled) => {
                return SubscribeResult::new(false, "failed", "操作已取消");
            }
            Err(err) => {
                last_error = err.message();
                continue;
            }
        };
        let final_path = url_path(&response.final_url).to_lowercase();
        if final_path.contains("/login") {
            return SubscribeResult::new(false, "login_required", "PornHub Cookie 未登录或已失效");
        }
        if response.status_code == 404 {
            continue;
        }
        if response.status_code >= 400 {
            last_error = format!("HTTP {}", response.status_code);
            continue;
        }
        if let Some(action) = extract_unsubscribe_action(&response.text) {
            let referer = if response.final_url.is_empty() {
                url.as_str()
            } else {
                response.final_url.as_str()
            };
            return perform_unsubscribe(ctx, Some(&action), referer, norm_user, timeout).await;
        }
    }

    // Fallback when profile page is 404 / deleted or omits the button:
    // scan `/users/{logged_in_username}/subscriptions` to locate `data-userid`
    // and the page CSRF token, then invoke `/user/subscribe_remove_json`.
    let me = logged_in_username.trim();
    if !me.is_empty() {
        let subs_url = format!(
            "{PH_ORIGIN}/users/{}/subscriptions",
            quote(&me.to_lowercase(), "")
        );
        let main_sels = selectors.split_list("subs_page_main_container");
        let link_sels = selectors.split_list("subs_page_user_link_in_container");
        let target_low = norm_user.to_lowercase();
        let wanted_type = if norm_type == "channels" {
            "channel".to_owned()
        } else {
            norm_type.clone()
        };
        let mut scan_complete = false;
        let mut page_num: i64 = 1;

        while page_num <= 50 {
            if ctx.is_cancelled() {
                return SubscribeResult::new(false, "failed", "操作已取消");
            }
            let current_url = format!("{subs_url}?page={page_num}");
            let options = FetchOptions::get()
                .headers(no_cache_headers.clone())
                .timeout_secs(timeout.max(5.0))
                .max_retries(1)
                .log_label(format!("查找 {norm_user} 订阅记录（第 {page_num} 页）"));
            let response = match ctx.fetch_with_pow(&current_url, options).await {
                Ok(resp) => resp,
                Err(TaskHttpError::Cancelled) => {
                    return SubscribeResult::new(false, "failed", "操作已取消");
                }
                Err(err) => {
                    scan_complete = false;
                    last_error = err.message();
                    break;
                }
            };
            if response.status_code == 404 && page_num > 1 {
                scan_complete = true;
                break;
            }
            if response.status_code >= 400 {
                scan_complete = false;
                last_error = format!("HTTP {}", response.status_code);
                break;
            }
            let final_path = url_path(&response.final_url).to_lowercase();
            if final_path.contains("/login") {
                return SubscribeResult::new(
                    false,
                    "login_required",
                    "PornHub Cookie 未登录或已失效",
                );
            }
            if !final_path.is_empty() && !final_path.contains("/subscriptions") {
                scan_complete = false;
                break;
            }

            let page_token = extract_ph_csrf_token(&response.text);
            let matched_exact = {
                let document = parse_document(&response.text);
                let tree = document.root_element();
                let empty = select_one(
                    tree,
                    &[
                        ".noSubscriptions".to_owned(),
                        ".emptySubscriptions".to_owned(),
                    ],
                )
                .is_some();
                let Some(container) = select_one(tree, &main_sels) else {
                    scan_complete = empty;
                    last_error = "未识别到订阅列表，无法确认退订状态".to_owned();
                    break;
                };
                let links = select_many(container, &link_sels);
                if links.is_empty() {
                    scan_complete = empty
                        || container.children().all(|node| {
                            node.value()
                                .as_text()
                                .is_some_and(|text| text.trim().is_empty())
                        });
                    last_error = "无法确认订阅列表是否为空".to_owned();
                    break;
                } else {
                    let mut exact: Option<(String, String, String, String)> = None;
                    for link in links {
                        let href = link.attr("href").unwrap_or("").trim();
                        let parts = subscription_url_parts(href);
                        if parts.len() != 2 {
                            return SubscribeResult::new(
                                false,
                                "failed",
                                "订阅列表格式发生变化，无法确认退订状态",
                            );
                        }
                        let mut utype = parts[0].to_lowercase();
                        if utype == "channels" {
                            utype = "channel".to_owned();
                        }
                        let same_kind = wanted_type == utype
                            || (matches!(wanted_type.as_str(), "" | "auto" | "model" | "pornstar")
                                && matches!(utype.as_str(), "model" | "pornstar"));
                        if !same_kind || !parts[1].eq_ignore_ascii_case(&target_low) {
                            continue;
                        }
                        let uid = find_ph_subscription_card_user_id(link, Some(container));
                        let Some(token) = page_token.as_ref().filter(|_| !uid.is_empty()) else {
                            return SubscribeResult::new(
                                false,
                                "failed",
                                "仍在订阅列表中，但缺少取消订阅信息，请刷新后重试",
                            );
                        };
                        exact = Some((utype, uid, token.clone(), current_url.clone()));
                        break;
                    }
                    exact
                }
            };
            if let Some((utype, uid, token, referer)) = matched_exact {
                let unsub_path = if utype == "channel" {
                    format!("/channel/subscribe_remove_json?id={uid}&token={token}")
                } else {
                    format!("/user/subscribe_remove_json?id={uid}&token={token}")
                };
                let action = SubscribeAction {
                    unsubscribe_url: unsub_path,
                    already_subscribed: true,
                    creator_id: uid,
                    ..SubscribeAction::default()
                };
                return perform_unsubscribe(ctx, Some(&action), &referer, norm_user, timeout).await;
            }
            page_num += 1;
        }

        if scan_complete && page_num <= 50 {
            return SubscribeResult::new(
                true,
                "already_unsubscribed",
                "PornHub 订阅列表中已不存在该账号",
            );
        }
    }

    SubscribeResult::new(
        false,
        "failed",
        if last_error.is_empty() {
            "未找到该 PornHub 账号的取消订阅入口".to_owned()
        } else {
            format!("获取取消订阅入口失败：{last_error}")
        },
    )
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
        if let Some(detected) = parse_target_type_from_url(&response.final_url)
            && matches!(detected.as_str(), "model" | "pornstar" | "channel")
        {
            return Some(detected);
        }
    }
    None
}

fn subscription_url_parts(href: &str) -> Vec<String> {
    raw_path_parts(href)
}

fn resolve_avatar_url(base_url: &str, raw: &str) -> String {
    let joined = urljoin(base_url, raw.trim());
    if let Ok(parsed) = url::Url::parse(&joined)
        && matches!(parsed.scheme(), "http" | "https")
    {
        return joined;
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
