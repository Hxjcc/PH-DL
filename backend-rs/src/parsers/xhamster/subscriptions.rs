//! xHamster subscription import, cookie validation, and subscribe execution.

use std::collections::{BTreeMap, HashMap, HashSet};

use serde_json::{Map, Value, json};

use crate::parsers::client::{
    FetchOptions, TaskHttpClientConfig, TaskHttpContext, TaskHttpError, parse_cookie_string,
};
use crate::parsers::pornhub::target::{
    SubscribeAction, SubscribeResult, SubscriptionFetchError, SubscriptionList,
};
use crate::parsers::pornhub::video::{truthy_value_string, value_is_truthy};
use crate::parsers::util::url_path;
use crate::parsers::xhamster::url::{XH_ORIGIN, parse_xhamster_target_from_url};
use crate::parsers::xhamster::video::{
    extract_user_id_from_avatar_url, extract_xhamster_initials, normalize_thumb_url, xh_headers,
};

pub const XH_SUBSCRIBE_API_URL: &str = "https://xhamster.com/api/front/subscribe/entity";
pub const XH_DEFAULT_CSRF_TOKEN: &str = "1";

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct XHamsterSubscriptionItem {
    pub target_type: String,
    pub username: String,
    pub display_name: String,
    pub avatar_url: String,
    pub bound_username: String,
    pub bound_display_name: String,
}

fn value_to_i64(value: Option<&Value>) -> Option<i64> {
    let value = value?;
    if value.is_boolean() {
        return None;
    }
    match value {
        Value::Number(number) => {
            if let Some(int) = number.as_i64() {
                Some(int)
            } else {
                number.as_f64().filter(|f| f.is_finite()).map(|f| f as i64)
            }
        }
        Value::String(text) => text.trim().parse::<i64>().ok(),
        _ => None,
    }
}

fn build_subscribe_action_from_props(props: Option<&Value>) -> Option<SubscribeAction> {
    let props = props?.as_object()?;
    let mut model_name = truthy_value_string(props.get("modelName"))
        .trim()
        .to_owned();
    if model_name == "shortUserModel" {
        model_name = "userModel".to_owned();
    }
    let raw_id = props.get("id");
    if raw_id.is_some_and(Value::is_boolean) {
        return None;
    }
    let entity_id = value_to_i64(raw_id)?;
    if model_name.is_empty() || entity_id <= 0 {
        return None;
    }
    Some(SubscribeAction {
        subscribe_url: XH_SUBSCRIBE_API_URL.to_owned(),
        already_subscribed: value_is_truthy(props.get("subscribed")),
        login_required: false,
        creator_id: format!("{model_name}:{entity_id}"),
        site: "xhamster".to_owned(),
        entity_model: model_name,
        entity_id,
    })
}

/// Extract xHamster subscribe button metadata from list, profile, or video
/// `window.initials`.
pub fn extract_xhamster_subscribe_action(
    initials: Option<&Map<String, Value>>,
) -> Option<SubscribeAction> {
    let initials = initials?;
    let layout_page = initials.get("layoutPage").and_then(Value::as_object);
    let channel_landing = layout_page.and_then(|map| map.get("channelLandingInfoProps"));
    let candidates: Vec<Option<&Map<String, Value>>> = vec![
        initials.get("infoComponent").and_then(Value::as_object),
        channel_landing.and_then(Value::as_object),
        initials
            .get("subscriptionComponent")
            .and_then(Value::as_object),
    ];
    for container in candidates {
        let Some(container) = container else {
            continue;
        };
        if let Some(buttons) = container
            .get("subscribeButtonsProps")
            .and_then(Value::as_object)
        {
            if let Some(action) =
                build_subscribe_action_from_props(buttons.get("subscribeButtonProps"))
            {
                return Some(action);
            }
        }
        if let Some(action) =
            build_subscribe_action_from_props(container.get("subscribeButtonProps"))
        {
            return Some(action);
        }
    }
    if let Some(profile) = initials.get("profile").and_then(Value::as_object) {
        if truthy_value_string(profile.get("modelName")).trim() == "userModel" {
            let raw_id = profile.get("id");
            let user_id = if raw_id.is_some_and(Value::is_boolean) {
                0
            } else {
                value_to_i64(raw_id).unwrap_or(0)
            };
            if user_id > 0 {
                return Some(SubscribeAction {
                    subscribe_url: XH_SUBSCRIBE_API_URL.to_owned(),
                    already_subscribed: value_is_truthy(profile.get("isSubscribed"))
                        || value_is_truthy(profile.get("subscribed")),
                    login_required: false,
                    creator_id: format!("userModel:{user_id}"),
                    site: "xhamster".to_owned(),
                    entity_model: "userModel".to_owned(),
                    entity_id: user_id,
                });
            }
        }
    }
    None
}

pub fn extract_xhamster_subscribe_action_from_html(html: &str) -> Option<SubscribeAction> {
    extract_xhamster_subscribe_action(extract_xhamster_initials(html).as_ref())
}

fn extract_msg_and_extras(parsed: Option<&Value>) -> (String, Map<String, Value>) {
    match parsed {
        Some(Value::Object(map)) => {
            let extras = map
                .get("extras")
                .and_then(Value::as_object)
                .cloned()
                .unwrap_or_default();
            let mut message = truthy_value_string(map.get("message"));
            if message.is_empty() {
                message = truthy_value_string(map.get("error"));
            }
            if message.is_empty() {
                message = truthy_value_string(extras.get("message"));
            }
            (message.trim().to_owned(), extras)
        }
        Some(Value::Array(items)) => {
            if let Some(Value::Object(first)) = items.first() {
                let extras = first
                    .get("extras")
                    .and_then(Value::as_object)
                    .cloned()
                    .unwrap_or_default();
                let mut message = truthy_value_string(extras.get("message"));
                if message.is_empty() {
                    message = truthy_value_string(first.get("message"));
                }
                if message.is_empty() {
                    message = truthy_value_string(first.get("error"));
                }
                return (message.trim().to_owned(), extras);
            }
            (String::new(), Map::new())
        }
        _ => (String::new(), Map::new()),
    }
}

fn has_login_token(lower_msg: &str) -> bool {
    ["login", "log in", "sign in", "authorized", "guest", "auth"]
        .iter()
        .any(|token| lower_msg.contains(token))
}

fn has_already_token(lower_msg: &str) -> bool {
    lower_msg.contains("already") && lower_msg.contains("subscrib")
}

fn is_missing_user_id(value: Option<&Value>) -> bool {
    match value {
        None | Some(Value::Null) => true,
        Some(Value::Bool(flag)) => !*flag,
        Some(Value::Number(number)) => number.as_f64().is_some_and(|n| n == 0.0),
        Some(Value::String(text)) => text.is_empty(),
        _ => false,
    }
}

/// Invoke xHamster's `/api/front/subscribe/entity` endpoint with double-submit
/// CSRF.
pub async fn subscribe_xhamster_from_action(
    ctx: &TaskHttpContext,
    action: Option<&SubscribeAction>,
    referer_url: &str,
    label: &str,
    timeout: f64,
) -> SubscribeResult {
    let subscription_result = |ok: bool, status: &str, message: String| SubscribeResult {
        ok,
        status: status.to_owned(),
        message,
        avatar_url: String::new(),
        profile_path: String::new(),
    };
    let Some(action) = action else {
        return subscription_result(
            false,
            "not_found",
            "页面未找到 xHamster 订阅信息".to_owned(),
        );
    };
    if action.entity_model.is_empty() || action.entity_id <= 0 {
        return subscription_result(
            false,
            "not_found",
            "页面未找到 xHamster 订阅信息".to_owned(),
        );
    }
    if action.already_subscribed {
        return subscription_result(true, "already_subscribed", "已订阅".to_owned());
    }
    let has_configured_cookie = ctx.has_base_cookies();
    if !has_configured_cookie || ctx.cookie_string(true).trim().is_empty() {
        return subscription_result(
            false,
            "login_required",
            "未配置 xHamster Cookie，无法自动订阅".to_owned(),
        );
    }
    let merged_cookies = ctx.merged_cookies(None, true);
    let mut csrf_token = merged_cookies
        .get("x_csrf_token")
        .map(|value| value.trim().to_owned())
        .unwrap_or_default();
    if csrf_token.is_empty() {
        csrf_token = XH_DEFAULT_CSRF_TOKEN.to_owned();
        ctx.discard_deleted_cookie("x_csrf_token");
        ctx.set_session_cookie("x_csrf_token", &csrf_token);
    }
    let entity_model = if action.entity_model == "shortUserModel" {
        "userModel".to_owned()
    } else {
        action.entity_model.clone()
    };
    let payload = json!({
        "entityModel": entity_model,
        "entityID": action.entity_id,
        "state": true,
    });
    let payload_text = serde_json::to_string(&payload).unwrap_or_else(|_| "{}".to_owned());
    let mut headers = BTreeMap::new();
    headers.insert(
        "Content-Type".to_owned(),
        "text/plain;charset=UTF-8".to_owned(),
    );
    headers.insert("X-Requested-With".to_owned(), "XMLHttpRequest".to_owned());
    headers.insert("X-CSRF-Token".to_owned(), csrf_token);
    headers.insert("Origin".to_owned(), XH_ORIGIN.to_owned());
    headers.insert(
        "Referer".to_owned(),
        if referer_url.is_empty() {
            format!("{XH_ORIGIN}/")
        } else {
            referer_url.to_owned()
        },
    );
    headers.insert("Accept".to_owned(), "*/*".to_owned());
    let label_text = if !label.is_empty() {
        label.to_owned()
    } else if !action.creator_id.is_empty() {
        action.creator_id.clone()
    } else {
        "博主".to_owned()
    };
    let options = FetchOptions::post()
        .headers(headers)
        .body_text(payload_text)
        .timeout_secs(timeout.max(5.0))
        .max_retries(1)
        .log_label(format!("xHamster 订阅 {label_text}"));
    let response = match ctx.fetch_with_pow(XH_SUBSCRIBE_API_URL, options).await {
        Ok(response) => response,
        Err(TaskHttpError::Cancelled) => {
            return subscription_result(false, "failed", "操作已取消".to_owned());
        }
        Err(err) => {
            return subscription_result(
                false,
                "failed",
                if err.message().is_empty() {
                    "xHamster 订阅请求失败".to_owned()
                } else {
                    err.message()
                },
            );
        }
    };
    let parsed: Option<Value> = if response.text.trim().is_empty() {
        None
    } else {
        serde_json::from_str::<Value>(&response.text).ok()
    };
    let (message, extras) = extract_msg_and_extras(parsed.as_ref());
    let lower_msg = message.to_lowercase();
    let status = response.status_code;

    if status == 401 || status == 403 {
        if value_is_truthy(extras.get("showCaptcha")) {
            return subscription_result(
                false,
                "failed",
                "xHamster 订阅触发人机验证，请稍后重试".to_owned(),
            );
        }
        return subscription_result(
            false,
            "login_required",
            if message.is_empty() {
                "xHamster Cookie 未登录或已失效".to_owned()
            } else {
                message
            },
        );
    }
    if status >= 400 {
        if has_already_token(&lower_msg) {
            return subscription_result(
                true,
                "already_subscribed",
                if message.is_empty() {
                    "已订阅".to_owned()
                } else {
                    message
                },
            );
        }
        if has_login_token(&lower_msg) {
            return subscription_result(
                false,
                "login_required",
                if message.is_empty() {
                    "xHamster Cookie 未登录或已失效".to_owned()
                } else {
                    message
                },
            );
        }
        return subscription_result(
            false,
            "failed",
            if message.is_empty() {
                format!("HTTP {status}")
            } else {
                message
            },
        );
    }

    if let Some(Value::Array(_)) = parsed {
        let raw_result = extras.get("result");
        let user_type = truthy_value_string(extras.get("userType"))
            .trim()
            .to_lowercase();
        let user_id = extras.get("userId");
        if raw_result == Some(&Value::Bool(true)) {
            return subscription_result(
                true,
                "subscribed",
                if message.is_empty() {
                    "Subscribed.".to_owned()
                } else {
                    message
                },
            );
        }
        if has_already_token(&lower_msg) {
            return subscription_result(
                true,
                "already_subscribed",
                if message.is_empty() {
                    "已订阅".to_owned()
                } else {
                    message
                },
            );
        }
        if user_type == "guest" || is_missing_user_id(user_id) || has_login_token(&lower_msg) {
            return subscription_result(
                false,
                "login_required",
                if message.is_empty() {
                    "xHamster Cookie 未登录或已失效".to_owned()
                } else {
                    message
                },
            );
        }
        return subscription_result(
            false,
            "failed",
            if message.is_empty() {
                "xHamster 订阅未成功".to_owned()
            } else {
                message
            },
        );
    }
    if let Some(Value::Object(map)) = parsed {
        if value_is_truthy(map.get("error")) && !value_is_truthy(map.get("message")) {
            if has_already_token(&lower_msg) {
                return subscription_result(
                    true,
                    "already_subscribed",
                    if message.is_empty() {
                        "已订阅".to_owned()
                    } else {
                        message
                    },
                );
            }
            if has_login_token(&lower_msg) {
                return subscription_result(
                    false,
                    "login_required",
                    if message.is_empty() {
                        "xHamster Cookie 未登录或已失效".to_owned()
                    } else {
                        message
                    },
                );
            }
            return subscription_result(
                false,
                "failed",
                if message.is_empty() {
                    "xHamster 订阅未成功".to_owned()
                } else {
                    message
                },
            );
        }
        if has_already_token(&lower_msg) {
            return subscription_result(
                true,
                "already_subscribed",
                if message.is_empty() {
                    "已订阅".to_owned()
                } else {
                    message
                },
            );
        }
        return subscription_result(
            true,
            "subscribed",
            if message.is_empty() {
                "Subscribed.".to_owned()
            } else {
                message
            },
        );
    }

    subscription_result(false, "failed", "订阅响应不是有效 JSON".to_owned())
}

pub async fn perform_xhamster_subscribe(
    ctx: &TaskHttpContext,
    action: Option<&SubscribeAction>,
    referer_url: &str,
    label: &str,
    timeout: f64,
) -> SubscribeResult {
    subscribe_xhamster_from_action(ctx, action, referer_url, label, timeout).await
}

fn format_cookie_valid_message(username: &str) -> String {
    let user = username.trim();
    if user.is_empty() {
        "Cookie 有效".to_owned()
    } else {
        format!("Cookie 有效（当前账号: {user}）")
    }
}

/// Validate xHamster Cookie via `/my/favorites/videos`. Returns
/// `(valid, message, username)`.
pub async fn check_xhamster_cookie_valid(
    cookie_str: &str,
    proxy_url: Option<&str>,
    timeout: f64,
) -> (bool, String, String) {
    let cookies = parse_cookie_string(Some(cookie_str));
    if cookies.is_empty() {
        return (false, "未配置 Cookie".to_owned(), String::new());
    }
    let mut config = TaskHttpClientConfig::default()
        .cookie_str(cookie_str)
        .site("xhamster")
        .concurrency(1)
        .timeout_secs(timeout)
        .max_retries(1)
        .retry_delay_base(1.0)
        .retry_delay_max(4.0);
    if let Some(proxy) = proxy_url.map(str::trim).filter(|value| !value.is_empty()) {
        config = config.proxy_url(proxy.to_owned());
    }
    let ctx = match TaskHttpContext::new(config) {
        Ok(ctx) => ctx,
        Err(err) => {
            return (false, format!("Cookie 校验失败: {err}"), String::new());
        }
    };
    check_xhamster_cookie_valid_with_context(&ctx, timeout).await
}

/// Validate an xHamster Cookie using an existing (possibly mocked) HTTP
/// context. Used by [`check_xhamster_cookie_valid`] and unit tests.
pub async fn check_xhamster_cookie_valid_with_context(
    ctx: &TaskHttpContext,
    timeout: f64,
) -> (bool, String, String) {
    let options = FetchOptions::get()
        .headers(xh_headers(""))
        .timeout_secs(timeout)
        .max_retries(1)
        .log_label("Cookie 校验");
    let response = match ctx
        .fetch_with_pow(&format!("{XH_ORIGIN}/my/favorites/videos"), options)
        .await
    {
        Ok(response) => response,
        Err(err) => {
            let message = if err.message().is_empty() {
                "请求失败".to_owned()
            } else {
                err.message()
            };
            return (false, format!("Cookie 校验失败: {message}"), String::new());
        }
    };
    if response.status_code >= 400 {
        return (
            false,
            format!("校验请求返回 HTTP {}", response.status_code),
            String::new(),
        );
    }
    if response.final_url.to_lowercase().contains("/login") {
        return (
            false,
            "Cookie 已失效（重定向到登录页）".to_owned(),
            String::new(),
        );
    }
    let Some(initials) = extract_xhamster_initials(&response.text) else {
        return (false, "无法解析页面登录态".to_owned(), String::new());
    };
    let user_id_valid = initials
        .get("userId")
        .and_then(Value::as_i64)
        .is_some_and(|id| id > 0);
    let profile = initials.get("profile").and_then(Value::as_object);
    let profile_name = profile
        .map(|map| truthy_value_string(map.get("name")))
        .unwrap_or_default();
    let username = if !profile_name.trim().is_empty() {
        profile_name.trim().to_owned()
    } else {
        truthy_value_string(initials.get("userName"))
            .trim()
            .to_owned()
    };
    if user_id_valid || !username.is_empty() {
        (true, format_cookie_valid_message(&username), username)
    } else {
        (false, "Cookie 未登录或已失效".to_owned(), String::new())
    }
}

#[allow(clippy::too_many_arguments)]
fn add_subscription_item(
    results: &mut Vec<XHamsterSubscriptionItem>,
    seen: &mut HashSet<(String, String)>,
    utype: &str,
    slug: &str,
    display_name: &str,
    avatar_url: &str,
    bound_username: &str,
    bound_display_name: &str,
) -> Option<usize> {
    let clean_slug = slug.trim();
    if clean_slug.is_empty() {
        return None;
    }
    let key = (utype.to_owned(), clean_slug.to_lowercase());
    if !seen.insert(key) {
        return None;
    }
    let display_trimmed = display_name.trim();
    let display = if display_trimmed.is_empty() {
        clean_slug.to_owned()
    } else {
        html_escape::decode_html_entities(display_trimmed).into_owned()
    };
    let bound_name = {
        let trimmed = bound_display_name.trim();
        if trimmed.is_empty() {
            String::new()
        } else {
            html_escape::decode_html_entities(trimmed).into_owned()
        }
    };
    results.push(XHamsterSubscriptionItem {
        target_type: utype.to_owned(),
        username: clean_slug.to_owned(),
        display_name: display,
        avatar_url: avatar_url.to_owned(),
        bound_username: bound_username.trim().to_owned(),
        bound_display_name: bound_name,
    });
    Some(results.len() - 1)
}

#[allow(clippy::too_many_arguments)]
async fn fetch_subscription_page(
    ctx: &TaskHttpContext,
    section: &str,
    label: &str,
    number: i64,
    req_timeout: f64,
    subs_headers: &BTreeMap<String, String>,
    warnings: &mut Vec<String>,
    successful_sections: &mut usize,
) -> Option<Map<String, Value>> {
    let base = format!("{XH_ORIGIN}/my/subscriptions/{section}");
    if ctx.is_cancelled() {
        warnings.push(format!("{label}订阅获取已取消"));
        return None;
    }
    let url = if number == 1 {
        base
    } else {
        format!("{base}/{number}")
    };
    let options = FetchOptions::get()
        .headers(subs_headers.clone())
        .timeout_secs(req_timeout)
        .log_label(format!("xHamster {label}订阅第 {number} 页"));
    let response = match ctx.fetch_with_pow(&url, options).await {
        Ok(response) => response,
        Err(err) => {
            if err.message().starts_with("网络错误") {
                warnings.push(format!("{label}订阅第 {number} 页连接中断或超时"));
            } else {
                warnings.push(format!("{label}订阅第 {number} 页获取失败"));
            }
            return None;
        }
    };
    let final_url = response.final_url.clone();
    let final_low = final_url.to_lowercase();
    if response.status_code >= 400 || final_low.contains("/login") {
        warnings.push(format!("{label}订阅第 {number} 页获取失败"));
        return None;
    }
    let final_path = url_path(&final_url).trim_end_matches('/').to_lowercase();
    let initials = extract_xhamster_initials(&response.text).unwrap_or_default();
    let expected_prefix = format!("/my/subscriptions/{section}");
    if !final_path.contains(&expected_prefix) {
        let empty_state = initials
            .get("subscriptionsEmptyStateComponent")
            .and_then(Value::as_object);
        let is_logged_out = empty_state
            .and_then(|map| map.get("isAuth"))
            .is_some_and(|value| *value == Value::Bool(false));
        let logged_in_marker = value_is_truthy(initials.get("userId"))
            || initials.get("profile").is_some_and(Value::is_object)
            || empty_state
                .and_then(|map| map.get("isAuth"))
                .is_some_and(|value| *value == Value::Bool(true))
            || initials
                .get("subscriptionsPageComponent")
                .is_some_and(Value::is_object);
        if final_path == "/my/subscriptions" && !is_logged_out && logged_in_marker {
            if number == 1 {
                *successful_sections += 1;
            }
            return Some(Map::new());
        }
        warnings.push(format!("{label}订阅第 {number} 页获取失败"));
        return None;
    }
    let layout = initials.get("layoutPage").and_then(Value::as_object);
    let channel_section = initials
        .get("channelsSectionComponent")
        .and_then(Value::as_object);
    let valid = if section == "users" {
        let users_col = initials.get("subscriptionsUsersCollection");
        users_col
            .is_some_and(|value| value.is_array() || value.as_object().is_some_and(Map::is_empty))
            || initials
                .get("subscriptionsUsersPaging")
                .is_some_and(Value::is_object)
    } else {
        let sec_items = layout.and_then(|map| map.get(section));
        let mut valid = sec_items
            .is_some_and(|value| value.is_array() || value.as_object().is_some_and(Map::is_empty));
        if !valid && section == "channels" {
            if let Some(channel_section) = channel_section {
                valid = channel_section.get("channels").is_some_and(|value| {
                    value.is_array() || value.as_object().is_some_and(Map::is_empty)
                });
            }
        }
        valid
    };
    if !valid {
        warnings.push(format!("{label}订阅第 {number} 页结构异常"));
        return None;
    }
    if number == 1 {
        *successful_sections += 1;
    }
    Some(initials)
}

fn pagination_last_page(initials: &Map<String, Value>) -> Option<i64> {
    let pagination = initials
        .get("paginationProps")
        .filter(|value| value_is_truthy(Some(value)))
        .or_else(|| {
            initials
                .get("paginationComponent")
                .filter(|value| value_is_truthy(Some(value)))
        })
        .and_then(Value::as_object);
    pagination
        .and_then(|map| map.get("lastPageNumber"))
        .and_then(Value::as_i64)
}

/// Fetch logged-in xHamster subscriptions with creator-bound uploader aliases
/// attached.
pub async fn fetch_xhamster_subscriptions_detailed(
    ctx: &TaskHttpContext,
    timeout: f64,
) -> Result<SubscriptionList<XHamsterSubscriptionItem>, SubscriptionFetchError> {
    let mut results: SubscriptionList<XHamsterSubscriptionItem> = SubscriptionList::default();
    let mut warnings: Vec<String> = Vec::new();
    let mut successful_sections = 0usize;
    let mut seen: HashSet<(String, String)> = HashSet::new();
    let mut uid_to_creator_idx: HashMap<i64, usize> = HashMap::new();
    let mut slug_to_creator_idx: HashMap<String, usize> = HashMap::new();
    let req_timeout = timeout.max(5.0);
    let mut subs_headers = xh_headers("");
    subs_headers.insert("Cache-Control".to_owned(), "no-cache".to_owned());
    subs_headers.insert("Pragma".to_owned(), "no-cache".to_owned());

    // 1. Pornstars & Creators
    let mut hit_page_limit = true;
    for page_num in 1..=20i64 {
        let Some(initials) = fetch_subscription_page(
            ctx,
            "pornstars",
            "创作者",
            page_num,
            req_timeout,
            &subs_headers,
            &mut warnings,
            &mut successful_sections,
        )
        .await
        else {
            hit_page_limit = false;
            break;
        };
        let layout = initials
            .get("layoutPage")
            .and_then(Value::as_object)
            .cloned()
            .unwrap_or_default();
        let entries: Vec<Map<String, Value>> = layout
            .get("pornstars")
            .and_then(Value::as_array)
            .map(|items| {
                items
                    .iter()
                    .filter_map(|item| item.as_object().cloned())
                    .collect()
            })
            .unwrap_or_default();
        if entries.is_empty() {
            hit_page_limit = false;
            break;
        }
        let mut found_subscribed = 0usize;
        for item in &entries {
            let subscribed = item
                .get("subscriptionModel")
                .and_then(Value::as_object)
                .and_then(|model| model.get("subscribed"))
                == Some(&Value::Bool(true));
            if !subscribed {
                continue;
            }
            found_subscribed += 1;
            let page_url = truthy_value_string(item.get("pageURL")).trim().to_owned();
            let parsed = parse_xhamster_target_from_url(&page_url);
            let (utype, slug) = if let Some((target_type, slug)) = parsed {
                if matches!(target_type.as_str(), "creator" | "pornstar") {
                    (target_type, slug)
                } else {
                    let slug = truthy_value_string(item.get("inurl")).trim().to_owned();
                    let raw_type = truthy_value_string(item.get("type")).trim().to_lowercase();
                    (
                        if raw_type == "pornstar" {
                            "pornstar".to_owned()
                        } else {
                            "creator".to_owned()
                        },
                        slug,
                    )
                }
            } else {
                let slug = truthy_value_string(item.get("inurl")).trim().to_owned();
                let raw_type = truthy_value_string(item.get("type")).trim().to_lowercase();
                (
                    if raw_type == "pornstar" {
                        "pornstar".to_owned()
                    } else {
                        "creator".to_owned()
                    },
                    slug,
                )
            };
            let user_avatar = normalize_thumb_url(item.get("imageUserAvatarUrl"));
            let mut bound_uid = extract_user_id_from_avatar_url(&user_avatar);
            let mut bound_slug = String::new();
            let mut bound_name = String::new();
            if let Some(display_user) = item.get("displayUserModel").and_then(Value::as_object) {
                if let Some(du_id) = display_user.get("id").and_then(Value::as_i64) {
                    if du_id > 0 {
                        bound_uid = Some(du_id);
                    }
                }
                if let Some((du_type, du_slug)) = parse_xhamster_target_from_url(
                    truthy_value_string(display_user.get("pageURL")).trim(),
                ) {
                    if du_type == "users" {
                        bound_slug = du_slug;
                    }
                }
                bound_name = truthy_value_string(display_user.get("name"))
                    .trim()
                    .to_owned();
            }
            let avatar = if !user_avatar.is_empty() {
                user_avatar
            } else {
                let thumb = normalize_thumb_url(item.get("imageThumbUrl"));
                if !thumb.is_empty() {
                    thumb
                } else {
                    normalize_thumb_url(item.get("logoThumbUrl"))
                }
            };
            let raw_name = truthy_value_string(item.get("name"));
            let display_name = if raw_name.is_empty() {
                slug.clone()
            } else {
                raw_name
            };
            let bound_display = if !bound_name.is_empty() {
                bound_name
            } else {
                bound_slug.clone()
            };
            if let Some(idx) = add_subscription_item(
                &mut results.items,
                &mut seen,
                &utype,
                &slug,
                &display_name,
                &avatar,
                &bound_slug,
                &bound_display,
            ) {
                if let Some(uid) = bound_uid {
                    uid_to_creator_idx.insert(uid, idx);
                }
                if !bound_slug.is_empty() {
                    slug_to_creator_idx.insert(bound_slug.to_lowercase(), idx);
                }
            }
        }
        let last_page = pagination_last_page(&initials);
        if found_subscribed == 0 || last_page.is_none() || page_num >= last_page.unwrap_or(0) {
            hit_page_limit = false;
            break;
        }
    }
    if hit_page_limit {
        warnings.push("创作者订阅达到 20 页上限".to_owned());
    }

    // 2. Channels
    let mut hit_page_limit = true;
    for page_num in 1..=20i64 {
        let Some(initials) = fetch_subscription_page(
            ctx,
            "channels",
            "频道",
            page_num,
            req_timeout,
            &subs_headers,
            &mut warnings,
            &mut successful_sections,
        )
        .await
        else {
            hit_page_limit = false;
            break;
        };
        let layout = initials
            .get("layoutPage")
            .and_then(Value::as_object)
            .cloned()
            .unwrap_or_default();
        let mut entries: Vec<Map<String, Value>> = layout
            .get("channels")
            .and_then(Value::as_array)
            .map(|items| {
                items
                    .iter()
                    .filter_map(|item| item.as_object().cloned())
                    .collect()
            })
            .unwrap_or_default();
        if entries.is_empty() {
            if let Some(channels) = initials
                .get("channelsSectionComponent")
                .and_then(Value::as_object)
                .and_then(|section| section.get("channels"))
                .and_then(Value::as_array)
            {
                entries = channels
                    .iter()
                    .filter_map(|item| item.as_object().cloned())
                    .collect();
            }
        }
        if entries.is_empty() {
            hit_page_limit = false;
            break;
        }
        let mut found_subscribed = 0usize;
        for item in &entries {
            let subscribed = item
                .get("subscriptionModel")
                .and_then(Value::as_object)
                .and_then(|model| model.get("subscribed"))
                == Some(&Value::Bool(true));
            if !subscribed {
                continue;
            }
            found_subscribed += 1;
            let page_url = truthy_value_string(item.get("pageURL")).trim().to_owned();
            let parsed = parse_xhamster_target_from_url(&page_url);
            let slug = if let Some((target_type, slug)) = parsed {
                if target_type == "channel" {
                    slug
                } else {
                    truthy_value_string(item.get("inurl")).trim().to_owned()
                }
            } else {
                truthy_value_string(item.get("inurl")).trim().to_owned()
            };
            let avatar = {
                let logo = normalize_thumb_url(item.get("logoThumbUrl"));
                if !logo.is_empty() {
                    logo
                } else {
                    let thumb = normalize_thumb_url(item.get("imageThumbUrl"));
                    if !thumb.is_empty() {
                        thumb
                    } else {
                        normalize_thumb_url(item.get("thumbURL"))
                    }
                }
            };
            let raw_name = truthy_value_string(item.get("name"));
            let display_name = if raw_name.is_empty() {
                slug.clone()
            } else {
                raw_name
            };
            add_subscription_item(
                &mut results.items,
                &mut seen,
                "channel",
                &slug,
                &display_name,
                &avatar,
                "",
                "",
            );
        }
        let last_page = pagination_last_page(&initials);
        if found_subscribed == 0 || last_page.is_none() || page_num >= last_page.unwrap_or(0) {
            hit_page_limit = false;
            break;
        }
    }
    if hit_page_limit {
        warnings.push("频道订阅达到 20 页上限".to_owned());
    }

    // 3. Official Users subscriptions
    let mut hit_page_limit = true;
    for page_num in 1..=20i64 {
        let Some(initials) = fetch_subscription_page(
            ctx,
            "users",
            "用户",
            page_num,
            req_timeout,
            &subs_headers,
            &mut warnings,
            &mut successful_sections,
        )
        .await
        else {
            hit_page_limit = false;
            break;
        };
        let entries: Vec<Map<String, Value>> = match initials.get("subscriptionsUsersCollection") {
            Some(Value::Array(items)) if !items.is_empty() => items
                .iter()
                .filter_map(|item| item.as_object().cloned())
                .collect(),
            _ => {
                hit_page_limit = false;
                break;
            }
        };
        for item in &entries {
            let uid = item.get("id").and_then(Value::as_i64);
            let page_url = truthy_value_string(item.get("pageURL")).trim().to_owned();
            let parsed = parse_xhamster_target_from_url(&page_url);
            let slug = if let Some((target_type, slug)) = parsed {
                if target_type == "users" {
                    slug
                } else {
                    truthy_value_string(item.get("name")).trim().to_owned()
                }
            } else {
                truthy_value_string(item.get("name")).trim().to_owned()
            };
            let raw_name =
                html_escape::decode_html_entities(truthy_value_string(item.get("name")).trim())
                    .into_owned();
            let raw_name = if raw_name.is_empty() {
                slug.clone()
            } else {
                raw_name
            };
            let mut matched_idx: Option<usize> = None;
            if let Some(uid) = uid {
                if let Some(idx) = uid_to_creator_idx.get(&uid) {
                    matched_idx = Some(*idx);
                }
            }
            if matched_idx.is_none() && !slug.is_empty() {
                if let Some(idx) = slug_to_creator_idx.get(&slug.to_lowercase()) {
                    matched_idx = Some(*idx);
                }
            }
            if let Some(idx) = matched_idx {
                let target_item = &mut results.items[idx];
                if !slug.is_empty() && target_item.bound_username.is_empty() {
                    target_item.bound_username = slug;
                }
                if !raw_name.is_empty() && target_item.bound_display_name.is_empty() {
                    target_item.bound_display_name = raw_name;
                }
                continue;
            }
            if slug.is_empty() {
                continue;
            }
            let avatar = {
                let thumb = normalize_thumb_url(item.get("thumbURL"));
                if !thumb.is_empty() {
                    thumb
                } else {
                    let avatar_url = normalize_thumb_url(item.get("avatarURL"));
                    if !avatar_url.is_empty() {
                        avatar_url
                    } else {
                        normalize_thumb_url(item.get("imageUserAvatarUrl"))
                    }
                }
            };
            let display_name = if raw_name.is_empty() {
                slug.clone()
            } else {
                raw_name.clone()
            };
            add_subscription_item(
                &mut results.items,
                &mut seen,
                "users",
                &slug,
                &display_name,
                &avatar,
                "",
                "",
            );
        }
        let max_pages = initials
            .get("subscriptionsUsersPaging")
            .and_then(Value::as_object)
            .and_then(|pagination| pagination.get("maxPages"))
            .and_then(Value::as_i64);
        if max_pages.is_none() || page_num >= max_pages.unwrap_or(0) {
            hit_page_limit = false;
            break;
        }
    }
    if hit_page_limit {
        warnings.push("用户订阅达到 20 页上限".to_owned());
    }

    if successful_sections == 0 {
        return Err(SubscriptionFetchError(
            "xHamster 订阅获取失败，请检查登录状态并重试".to_owned(),
        ));
    }
    results.warning = warnings.join("，");
    Ok(results)
}

pub async fn fetch_xhamster_subscriptions(
    ctx: &TaskHttpContext,
    timeout: f64,
) -> Result<Vec<(String, String, String, String)>, SubscriptionFetchError> {
    let detailed = fetch_xhamster_subscriptions_detailed(ctx, timeout).await?;
    Ok(detailed
        .items
        .into_iter()
        .map(|item| {
            (
                item.target_type,
                item.username,
                item.display_name,
                item.avatar_url,
            )
        })
        .collect())
}
