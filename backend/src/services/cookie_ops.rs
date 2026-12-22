//! Cookie validation and auto-login helpers for PornHub and xHamster.
//!
//! Semantic port of `backend/app/services/cookie.py`.

use std::collections::HashMap;
use std::future::Future;
use std::panic::AssertUnwindSafe;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, LazyLock, Mutex};
use std::time::Duration;

use futures_util::FutureExt;
use regex::Regex;
use scraper::{ElementRef, Html, Selector};
use serde::Deserialize;
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};
use tokio::sync::watch;
use tokio::task::JoinHandle;

use crate::parsers::client::{
    CancelFlag, FetchOptions, PowFetchResult, TaskHttpClientConfig, TaskHttpContext,
    TaskTransportFn, parse_cookie_string,
};
use crate::parsers::html::{element_text, parse_document};
use crate::parsers::util::urljoin;
use crate::parsers::xhamster::subscriptions::check_xhamster_cookie_valid_with_context;
use crate::services::captcha::{
    self, CaptchaPoster, CaptchaSolution, DEFAULT_API_BASE, LogCallback, SolveRecaptchaOptions,
};

pub use crate::services::captcha::ERROR_CANCELLED;

pub const PORNHUB_LOGIN_URL: &str = "https://www.pornhub.com/login";
pub const PORNHUB_DEFAULT_SITEKEY: &str = "6LfyQRoUAAAAAApqS-inJxUwCOtvOHwKxJuZCsuv";
pub const XHAMSTER_LOGIN_URL: &str = "https://xhamster.com/login";
pub const XHAMSTER_LOGIN_API_URL: &str = "https://xhamster.com/api/front/user/login";
pub const XHAMSTER_DEFAULT_CSRF: &str = "1";
pub const XHAMSTER_RECAPTCHA_V2_KEY: &str = "6LdamIQUAAAAAOI6zxYRCbYtaLKkzfddgrWQForz";
pub const XHAMSTER_CAPTCHA_V2_TASK_TYPES: [&str; 2] =
    ["NoCaptchaTaskProxyless", "RecaptchaV2TaskProxyless"];
pub const XHAMSTER_DEFAULT_CAPTCHA_V2_TASK_TYPE: &str = "RecaptchaV2TaskProxyless";

static TEMPLATE_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?is)<template\b[^>]*>(.*?)</template>").expect("template regex")
});
static TOKEN_NAME_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"(?i)(token|csrf|_token)").expect("token name regex"));
static REDIRECT_NAME_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"(?i)redirect").expect("redirect name regex"));
static CSRF_META_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"(?i)(csrf|token)").expect("csrf meta regex"));
static SCRIPT_TOKEN_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(
        r#"(?i)(?:token|csrf_token|CSRF_TOKEN|_token)\s*[:=]\s*['"]([A-Za-z0-9\-._+%=]+)['"]"#,
    )
    .expect("script token regex")
});
static ANY_TOKEN_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r#"(?i)token['"]?\s*[:=]\s*['"]([A-Za-z0-9\-._+%=]+)['"]"#).expect("any token regex")
});
static SITEKEY_PATTERNS: LazyLock<Vec<Regex>> = LazyLock::new(|| {
    [
        r#"(?i)data-sitekey=["']([^"']+)["']"#,
        r#"(?i)recaptcha-key=["']([^"']+)["']"#,
        r#"(?i)gRecaptchaPublicKey\s*=\s*["']([^"']+)["']"#,
    ]
    .iter()
    .map(|pattern| Regex::new(pattern).expect("sitekey regex"))
    .collect()
});
static USER_ID_HREF_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"(?i)/users/([^/?#]+)").expect("user href regex"));
static DATA_USERNAME_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r#"(?i)data-username=["']([^"']{2,64})["']"#).expect("data username regex")
});
static USERNAME_JSON_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(
        r#"(?i)(?:"username"|'username'|\buser_name\b|\bcurrentUsername\b)\s*[:=]\s*["']([^"'\\]{2,64})["']"#,
    )
    .expect("username json regex")
});
static FALLBACK_USERNAME_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(
        r#"(?i)(?:\bcurrentUsername\b|"username"|'username'|\buser_name\b)\s*[:=]\s*["']([^"'\\]{2,64})["']"#,
    )
    .expect("fallback username regex")
});
static XH_RECAPTCHA_V2_KEY_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r#"(?i)["']?recaptchaKeyV2["']?\s*[:=]\s*["']([^"']+)["']"#)
        .expect("xh recaptcha key regex")
});
static AUTH_URL_SCHEME_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"(?i)\Ahttps?://").expect("auth url regex"));
static FORM_SELECTOR: LazyLock<Selector> =
    LazyLock::new(|| Selector::parse("form").expect("form selector"));
static INPUT_SELECTOR: LazyLock<Selector> =
    LazyLock::new(|| Selector::parse("input").expect("input selector"));
static META_SELECTOR: LazyLock<Selector> =
    LazyLock::new(|| Selector::parse("meta").expect("meta selector"));
static SCRIPT_SELECTOR: LazyLock<Selector> =
    LazyLock::new(|| Selector::parse("script").expect("script selector"));
static DATA_USER_SELECTOR: LazyLock<Selector> =
    LazyLock::new(|| Selector::parse("[data-username]").expect("data username selector"));
static USER_LINK_SELECTOR: LazyLock<Selector> =
    LazyLock::new(|| Selector::parse("a[href*='/users/']").expect("user link selector"));
static LABEL_SELECTOR: LazyLock<Selector> =
    LazyLock::new(|| Selector::parse("span, a, div, p").expect("label selector"));

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CookieCheckResult {
    pub valid: bool,
    pub message: String,
    pub logged_in_username: String,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct LoginResult {
    pub success: bool,
    pub cookie_str: String,
    pub logged_in_username: String,
    pub message: String,
}

pub type CookieLoginResult = LoginResult;

impl LoginResult {
    pub fn failure(message: impl Into<String>) -> Self {
        Self {
            success: false,
            message: message.into(),
            ..Self::default()
        }
    }
}

pub type SuccessCallback =
    Arc<dyn Fn(LoginResult) -> Pin<Box<dyn Future<Output = ()> + Send>> + Send + Sync>;

/// Injectable dependencies for cookie checks, logins, and captcha solving.
#[derive(Clone, Default)]
pub struct CookieOpsDeps {
    pub transport: Option<TaskTransportFn>,
    pub captcha_poster: Option<CaptchaPoster>,
    pub yescaptcha_api_base: Option<String>,
    /// Test-only override for the YesCaptcha poll interval.
    pub captcha_poll_interval: Option<f64>,
}

#[derive(Clone)]
pub struct LoginOptions {
    pub proxy_url: Option<String>,
    pub timeout: f64,
    pub yescaptcha_enabled: bool,
    pub yescaptcha_client_key: String,
    pub yescaptcha_api_base: String,
    pub yescaptcha_task_type: String,
    pub yescaptcha_timeout_seconds: f64,
    pub on_log: Option<LogCallback>,
    pub cancel: Option<CancelFlag>,
    pub on_success: Option<SuccessCallback>,
    pub deps: CookieOpsDeps,
}

impl Default for LoginOptions {
    fn default() -> Self {
        Self {
            proxy_url: None,
            timeout: 20.0,
            yescaptcha_enabled: false,
            yescaptcha_client_key: String::new(),
            yescaptcha_api_base: DEFAULT_API_BASE.to_owned(),
            yescaptcha_task_type: String::new(),
            yescaptcha_timeout_seconds: 300.0,
            on_log: None,
            cancel: None,
            on_success: None,
            deps: CookieOpsDeps::default(),
        }
    }
}

fn python_truthy(value: &Value) -> bool {
    match value {
        Value::Null => false,
        Value::Bool(flag) => *flag,
        Value::Number(number) => number.as_f64().is_some_and(|n| n != 0.0),
        Value::String(text) => !text.is_empty(),
        Value::Array(items) => !items.is_empty(),
        Value::Object(map) => !map.is_empty(),
    }
}

fn python_str_value(value: &Value) -> String {
    match value {
        Value::Null => "None".to_owned(),
        Value::Bool(true) => "True".to_owned(),
        Value::Bool(false) => "False".to_owned(),
        Value::String(text) => text.clone(),
        Value::Number(number) => number.to_string(),
        other => other.to_string(),
    }
}

fn truthy_string(value: Option<&Value>) -> Option<String> {
    value
        .filter(|value| python_truthy(value))
        .map(python_str_value)
}

fn first_truthy(data: &Map<String, Value>, keys: &[&str]) -> String {
    for key in keys {
        if let Some(text) = truthy_string(data.get(*key)) {
            return text.trim().to_owned();
        }
    }
    String::new()
}

fn truncate_chars(text: &str, max_chars: usize) -> String {
    text.chars().take(max_chars).collect()
}

fn error_or_request_failed(err: Option<String>) -> String {
    err.filter(|message| !message.is_empty())
        .unwrap_or_else(|| "请求失败".to_owned())
}

/// Resolve username without downgrading an existing mixed-case username (e.g. `Hxiay`) to lowercase.
pub fn prefer_cased_username(detected: &str, existing: &str) -> String {
    let det = detected.trim();
    let cur = existing.trim();
    if !det.is_empty() && !cur.is_empty() && det.to_lowercase() == cur.to_lowercase() {
        if det == det.to_lowercase() && cur != cur.to_lowercase() {
            return cur.to_owned();
        }
        return det.to_owned();
    }
    if !det.is_empty() {
        det.to_owned()
    } else {
        cur.to_owned()
    }
}

pub fn format_cookie_valid_message(username: &str) -> String {
    let user = username.trim();
    if user.is_empty() {
        "Cookie 有效".to_owned()
    } else {
        format!("Cookie 有效（当前账号: {user}）")
    }
}

pub fn format_login_success_message(site_label: &str, username: &str) -> String {
    let user = username.trim();
    let suffix = if user.is_empty() {
        String::new()
    } else {
        format!("（当前账号: {user}）")
    };
    format!("{site_label} 登录并更新 Cookie 成功{suffix}")
}

fn make_site_logger(site_label: &str, on_log: Option<LogCallback>) -> LogCallback {
    let prefix = format!("[{site_label} 登录] ");
    Arc::new(move |level: &str, message: &str| {
        let Some(on_log) = &on_log else {
            return;
        };
        let text = message.trim();
        if text.is_empty() {
            return;
        }
        if text.starts_with(&prefix) {
            on_log(level, text);
        } else {
            on_log(level, &format!("{prefix}{text}"));
        }
    })
}

fn log_login_outcome(emit: &LogCallback, result: LoginResult) -> LoginResult {
    if result.success {
        if result.logged_in_username.is_empty() {
            emit("INFO", "登录成功，Cookie 校验通过");
        } else {
            emit(
                "INFO",
                &format!(
                    "登录成功，Cookie 校验通过（当前账号: {}）",
                    result.logged_in_username
                ),
            );
        }
    } else {
        emit("WARNING", &format!("登录失败: {}", result.message));
    }
    result
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LoginPageConfig {
    pub token: String,
    pub redirect: String,
    pub from_value: String,
    pub sitekey: String,
    pub login_url: String,
}

impl Default for LoginPageConfig {
    fn default() -> Self {
        Self {
            token: String::new(),
            redirect: String::new(),
            from_value: "pc_login_modal_:login".to_owned(),
            sitekey: String::new(),
            login_url: "/front/authenticate".to_owned(),
        }
    }
}

fn extract_from_inputs<'a, I>(inputs: I) -> (Option<String>, Option<String>, Option<String>)
where
    I: IntoIterator<Item = ElementRef<'a>>,
{
    let mut token_val: Option<String> = None;
    let mut redirect_val: Option<String> = None;
    let mut from_val: Option<String> = None;
    for input in inputs {
        let name = input.value().attr("name").unwrap_or("").trim();
        let val = input.value().attr("value").unwrap_or("").trim();
        if name.is_empty() {
            continue;
        }
        if token_val.is_none() && !val.is_empty() && TOKEN_NAME_RE.is_match(name) {
            token_val = Some(val.to_owned());
        } else if redirect_val.is_none() && !val.is_empty() && REDIRECT_NAME_RE.is_match(name) {
            redirect_val = Some(val.to_owned());
        } else if from_val.is_none() && !val.is_empty() && name.eq_ignore_ascii_case("from") {
            from_val = Some(val.to_owned());
        }
    }
    (token_val, redirect_val, from_val)
}

/// Extract `(token, redirect, from)` from login HTML, including `<template>` login forms.
pub fn extract_login_form_fields(html: &str) -> (Option<String>, Option<String>, Option<String>) {
    let tree = parse_document(html);
    let template_docs: Vec<Html> = TEMPLATE_RE
        .captures_iter(html)
        .filter_map(|captures| captures.get(1))
        .map(|capture| capture.as_str())
        .filter(|inner| !inner.trim().is_empty())
        .map(parse_document)
        .collect();
    let mut docs: Vec<&Html> = Vec::with_capacity(1 + template_docs.len());
    docs.push(&tree);
    for doc in &template_docs {
        docs.push(doc);
    }
    let mut best_form_match: Option<(Option<String>, Option<String>, Option<String>)> = None;
    for doc in &docs {
        for form in doc.root_element().select(&FORM_SELECTOR) {
            let inputs = form.select(&INPUT_SELECTOR);
            let (tok, redir, frm) = extract_from_inputs(inputs);
            if tok.is_none() {
                continue;
            }
            let form_class = form.value().attr("class").unwrap_or("").to_lowercase();
            let form_id = form.value().attr("id").unwrap_or("").to_lowercase();
            let looks_login = form_class.contains("login")
                || form_id.contains("login")
                || frm
                    .as_deref()
                    .is_some_and(|value| value.to_lowercase().contains("login"));
            if looks_login {
                return (tok, redir, frm);
            }
            if best_form_match.is_none() {
                best_form_match = Some((tok, redir, frm));
            }
        }
    }
    if let Some(best) = best_form_match {
        return best;
    }

    let all_inputs: Vec<ElementRef<'_>> = docs
        .iter()
        .flat_map(|doc| {
            doc.root_element()
                .select(&INPUT_SELECTOR)
                .collect::<Vec<_>>()
        })
        .collect();
    let (tok, redir, frm) = extract_from_inputs(all_inputs);
    if tok.is_some() {
        return (tok, redir, frm);
    }

    for meta in tree.root_element().select(&META_SELECTOR) {
        let name = meta.value().attr("name").unwrap_or("").trim();
        let content = meta.value().attr("content").unwrap_or("").trim();
        if !name.is_empty() && !content.is_empty() && CSRF_META_RE.is_match(name) {
            return (Some(content.to_owned()), redir, frm);
        }
    }

    for script in tree.root_element().select(&SCRIPT_SELECTOR) {
        let text: String = script.text().collect();
        if let Some(captures) = SCRIPT_TOKEN_RE.captures(&text) {
            return (Some(captures[1].to_owned()), redir, frm);
        }
    }
    if let Some(captures) = ANY_TOKEN_RE.captures(html) {
        return (Some(captures[1].to_owned()), redir, frm);
    }
    (None, redir, frm)
}

pub fn extract_token_and_redirect(html: &str) -> (Option<String>, Option<String>) {
    let (token, redirect, _) = extract_login_form_fields(html);
    (token, redirect)
}

pub fn looks_like_login_page(html: &str) -> bool {
    if html.is_empty() {
        return false;
    }
    let lower = html.to_lowercase();
    if lower.contains("/front/authenticate")
        || lower.contains("id=\"login_form\"")
        || lower.contains("id='login_form'")
    {
        return true;
    }
    if lower.contains("<v-login-form") {
        return true;
    }
    if (lower.contains("id=\"usernamemodal\"") || lower.contains("id='usernamemodal'"))
        && (lower.contains("id=\"passwordmodal\"") || lower.contains("id='passwordmodal'"))
    {
        return true;
    }
    if (lower.contains("name=\"loginpage\"") || lower.contains("js-loginform"))
        && lower.contains("name=\"password\"")
    {
        return true;
    }
    false
}

pub fn is_auth_json_failure(data: &Map<String, Value>) -> bool {
    if data.get("error").is_some_and(python_truthy) {
        return true;
    }
    if let Some(value) = data.get("success") {
        return match value {
            Value::Bool(flag) => !flag,
            Value::Number(number) => number.as_f64().is_some_and(|n| n == 0.0),
            Value::String(text) => {
                let lowered = text.trim().to_lowercase();
                matches!(lowered.as_str(), "" | "0" | "false" | "no")
            }
            Value::Null => true,
            _ => false,
        };
    }
    false
}

pub fn is_auth_json_success(data: &Map<String, Value>) -> bool {
    if data.get("error").is_some_and(python_truthy) {
        return false;
    }
    let Some(value) = data.get("success") else {
        return false;
    };
    match value {
        Value::Bool(flag) => *flag,
        Value::Number(number) => number.as_f64().is_some_and(|n| n != 0.0),
        Value::String(text) => matches!(text.trim().to_lowercase().as_str(), "1" | "true" | "yes"),
        _ => false,
    }
}

pub fn is_captcha_required(data: &Map<String, Value>) -> bool {
    if let Some(value) = data.get("requireCaptcha") {
        match value {
            Value::String(text) => {
                if matches!(text.trim().to_lowercase().as_str(), "1" | "true" | "yes") {
                    return true;
                }
            }
            other if python_truthy(other) => return true,
            _ => {}
        }
    }
    let message = truthy_string(data.get("message"))
        .or_else(|| truthy_string(data.get("error")))
        .unwrap_or_default()
        .to_lowercase();
    message.contains("captcha") || message.contains("recaptcha") || message.contains("robot")
}

pub fn auth_message(data: &Map<String, Value>) -> String {
    first_truthy(data, &["message", "error", "errorDescription"])
}

pub fn friendly_auth_failure(message: &str) -> String {
    let lower = message.to_lowercase();
    if lower.contains("blocked") {
        return "PornHub 临时锁定了该账号（Your account has been blocked for one hour）。请等待约 1 小时后再试，期间不要频繁点击自动登录。".to_owned();
    }
    if lower.contains("invalid credential") {
        return "账号或密码错误 (Invalid credentials)。请检查设置中的 PornHub 账号密码，或手动粘贴浏览器 Cookie。".to_owned();
    }
    if lower.contains("captcha") || lower.contains("recaptcha") {
        return "PornHub 要求人机验证，请启用 YesCaptcha 后重试。".to_owned();
    }
    message.to_owned()
}

fn extract_connection_modal_configs(html: &str) -> Map<String, Value> {
    if html.is_empty() {
        return Map::new();
    }
    let marker = "connectionModalData";
    let Some(index) = html.find(marker) else {
        return Map::new();
    };
    let Some(relative) = html[index..].find('{') else {
        return Map::new();
    };
    let brace = index + relative;
    let mut deserializer = serde_json::Deserializer::from_str(&html[brace..]);
    let Ok(Value::Object(data)) = Value::deserialize(&mut deserializer) else {
        return Map::new();
    };
    data.get("configs")
        .and_then(Value::as_object)
        .cloned()
        .unwrap_or_default()
}

fn extract_sitekey(html: &str, configs: &Map<String, Value>) -> String {
    let configured = truthy_string(configs.get("captchaKey")).unwrap_or_default();
    let configured = configured.trim();
    if !configured.is_empty() {
        return configured.to_owned();
    }
    for pattern in SITEKEY_PATTERNS.iter() {
        if let Some(captures) = pattern.captures(html) {
            return captures[1].trim().to_owned();
        }
    }
    String::new()
}

pub fn extract_login_config(html: &str) -> LoginPageConfig {
    let configs = extract_connection_modal_configs(html);
    let (form_token, form_redirect, form_from) = extract_login_form_fields(html);

    let token = truthy_string(configs.get("token"))
        .or(form_token)
        .unwrap_or_default()
        .trim()
        .to_owned();
    let redirect = truthy_string(configs.get("redirectFieldValue"))
        .or(form_redirect)
        .unwrap_or_default()
        .trim()
        .to_owned();
    let from_value = truthy_string(configs.get("fromValue"))
        .or(form_from)
        .unwrap_or_else(|| "pc_login_modal_:login".to_owned())
        .trim()
        .to_owned();
    let login_url = truthy_string(configs.get("loginUrl"))
        .unwrap_or_else(|| "/front/authenticate".to_owned())
        .trim()
        .to_owned();
    LoginPageConfig {
        token,
        redirect,
        from_value,
        sitekey: extract_sitekey(html, &configs),
        login_url,
    }
}

fn login_payload(
    config: &LoginPageConfig,
    username: &str,
    password: &str,
    captcha_token: &str,
) -> Vec<u8> {
    let mut serializer = url::form_urlencoded::Serializer::new(String::new());
    serializer.append_pair("redirect", &config.redirect);
    serializer.append_pair("user_id", "");
    serializer.append_pair("intended_action", "");
    serializer.append_pair("token", &config.token);
    serializer.append_pair(
        "from",
        if config.from_value.is_empty() {
            "pc_login_modal_:login"
        } else {
            &config.from_value
        },
    );
    serializer.append_pair("email", username.trim());
    serializer.append_pair("password", password);
    if !captcha_token.is_empty() {
        serializer.append_pair("g-recaptcha-response", captcha_token);
    }
    serializer.finish().into_bytes()
}

fn origin_from_url(page_url: &str, default_host: &str) -> String {
    match url::Url::parse(page_url) {
        Ok(parsed) => {
            let scheme = if parsed.scheme().is_empty() {
                "https"
            } else {
                parsed.scheme()
            };
            let host = parsed.host_str().unwrap_or(default_host);
            match parsed.port() {
                Some(port) => format!("{scheme}://{host}:{port}"),
                None => format!("{scheme}://{host}"),
            }
        }
        Err(_) => format!("https://{default_host}"),
    }
}

async fn submit_login(
    ctx: &TaskHttpContext,
    config: &LoginPageConfig,
    username: &str,
    password: &str,
    timeout: f64,
    captcha_token: &str,
    page_url: &str,
) -> (
    Option<PowFetchResult>,
    Option<String>,
    Option<Map<String, Value>>,
) {
    let auth_raw = if config.login_url.trim().is_empty() {
        "/front/authenticate".to_owned()
    } else {
        config.login_url.clone()
    };
    let auth_url = if AUTH_URL_SCHEME_RE.is_match(&auth_raw) {
        auth_raw
    } else {
        urljoin(page_url, &auth_raw)
    };
    let origin = origin_from_url(page_url, "www.pornhub.com");
    let body = login_payload(config, username, password, captcha_token);
    let options = FetchOptions::post()
        .header("X-Requested-With", "XMLHttpRequest")
        .header(
            "Content-Type",
            "application/x-www-form-urlencoded; charset=UTF-8",
        )
        .header("Origin", origin)
        .header("Referer", page_url)
        .header("Accept", "application/json, text/javascript, */*; q=0.01")
        .body_bytes(body)
        .timeout_secs(timeout)
        .max_retries(1)
        .log_label("登录提交");
    match ctx.fetch_with_pow(&auth_url, options).await {
        Err(err) => (None, Some(err.message()), None),
        Ok(resp) => {
            let data = serde_json::from_str::<Value>(&resp.text)
                .ok()
                .and_then(|value| value.as_object().cloned());
            (Some(resp), None, data)
        }
    }
}

fn clean_username_candidate(raw: &str) -> String {
    let candidate = raw.trim().trim_matches('/');
    if candidate.is_empty()
        || candidate.chars().count() > 64
        || candidate.contains('/')
        || candidate.contains('?')
        || candidate.contains(' ')
    {
        return String::new();
    }
    let ignore = [
        "",
        "null",
        "none",
        "guest",
        "anonymous",
        "login",
        "signup",
        "settings",
        "security",
        "subscriptions",
        "profile",
        "my profile",
    ];
    if ignore.contains(&candidate.to_lowercase().as_str()) {
        return String::new();
    }
    candidate.to_owned()
}

/// Best-effort extraction of the logged-in PornHub username, preserving original capitalization.
pub fn extract_pornhub_logged_in_username(html: &str) -> String {
    if html.is_empty() {
        return String::new();
    }
    let tree = Html::parse_document(html);
    let mut profile_slug = String::new();
    let mut menu_containers: Vec<ElementRef<'_>> = Vec::new();
    for selector_text in ["#topRightProfileMenu", ".profileMenu", "#headerProfileMenu"] {
        if let Ok(selector) = Selector::parse(selector_text) {
            menu_containers.extend(tree.root_element().select(&selector));
        }
    }
    for container in menu_containers {
        for node in container.select(&DATA_USER_SELECTOR) {
            let data_user =
                clean_username_candidate(node.value().attr("data-username").unwrap_or(""));
            if !data_user.is_empty() {
                return data_user;
            }
        }
        for node in container.select(&USER_LINK_SELECTOR) {
            let href = node.value().attr("href").unwrap_or("").trim();
            let Some(captures) = USER_ID_HREF_RE.captures(href) else {
                continue;
            };
            let slug = clean_username_candidate(&captures[1]);
            if slug.is_empty() {
                continue;
            }
            let label = clean_username_candidate(&element_text(node));
            if !label.is_empty() && label.to_lowercase() == slug.to_lowercase() {
                return label;
            }
            if profile_slug.is_empty() {
                profile_slug = slug;
            }
        }
        if !profile_slug.is_empty() {
            for node in container.select(&LABEL_SELECTOR) {
                let label = clean_username_candidate(&element_text(node));
                if !label.is_empty()
                    && label.to_lowercase() == profile_slug.to_lowercase()
                    && label != label.to_lowercase()
                {
                    return label;
                }
            }
        }
    }

    if profile_slug.is_empty()
        && let Ok(selector) = Selector::parse("a[data-mxptext='Profile'][href*='/users/']")
    {
        for node in tree.root_element().select(&selector) {
            let href = node.value().attr("href").unwrap_or("").trim();
            let Some(captures) = USER_ID_HREF_RE.captures(href) else {
                continue;
            };
            let slug = clean_username_candidate(&captures[1]);
            if slug.is_empty() {
                continue;
            }
            let label = clean_username_candidate(&element_text(node));
            if !label.is_empty() && label.to_lowercase() == slug.to_lowercase() {
                return label;
            }
            profile_slug = slug;
            break;
        }
    }

    if !profile_slug.is_empty() {
        for pattern in [&*DATA_USERNAME_RE, &*USERNAME_JSON_RE] {
            for captures in pattern.captures_iter(html) {
                let candidate = clean_username_candidate(&captures[1]);
                if !candidate.is_empty()
                    && candidate.to_lowercase() == profile_slug.to_lowercase()
                    && candidate != candidate.to_lowercase()
                {
                    return candidate;
                }
            }
        }
        return profile_slug;
    }

    for pattern in [&*DATA_USERNAME_RE, &*FALLBACK_USERNAME_RE] {
        if let Some(captures) = pattern.captures(html) {
            let user = clean_username_candidate(&captures[1]);
            if !user.is_empty() {
                return user;
            }
        }
    }
    String::new()
}

async fn check_cookie_valid_with(
    cookie_str: &str,
    proxy_url: Option<&str>,
    timeout: f64,
    deps: &CookieOpsDeps,
    cancel: Option<&CancelFlag>,
) -> CookieCheckResult {
    let cookies = parse_cookie_string(Some(cookie_str));
    if cookies.is_empty() {
        return CookieCheckResult {
            valid: false,
            message: "未配置 Cookie".to_owned(),
            logged_in_username: String::new(),
        };
    }
    let mut config = TaskHttpClientConfig::default()
        .site("pornhub")
        .cookie_str(cookie_str)
        .concurrency(1)
        .timeout_secs(timeout)
        .max_retries(2)
        .retry_delay_base(1.5)
        .retry_delay_max(6.0);
    if let Some(proxy) = proxy_url.map(str::trim).filter(|value| !value.is_empty()) {
        config = config.proxy_url(proxy.to_owned());
    }
    if let Some(transport) = &deps.transport {
        config = config.transport(transport.clone());
    }
    if let Some(cancel) = cancel {
        config = config.cancel(cancel.clone());
    }
    let ctx = match TaskHttpContext::new(config) {
        Ok(ctx) => ctx,
        Err(err) => {
            return CookieCheckResult {
                valid: false,
                message: format!("Cookie 校验失败: {err}"),
                logged_in_username: String::new(),
            };
        }
    };
    let options = FetchOptions::get()
        .timeout_secs(timeout)
        .max_retries(2)
        .log_label("Cookie 校验");
    let response = match ctx
        .fetch_with_pow("https://www.pornhub.com/settings/security", options)
        .await
    {
        Ok(response) => response,
        Err(err) => {
            if err.is_cancelled() || ctx.is_cancelled() {
                return CookieCheckResult {
                    valid: false,
                    message: "操作已取消".to_owned(),
                    logged_in_username: String::new(),
                };
            }
            let message = if err.message().is_empty() {
                "请求失败".to_owned()
            } else {
                err.message()
            };
            return CookieCheckResult {
                valid: false,
                message: format!("Cookie 校验失败: {message}"),
                logged_in_username: String::new(),
            };
        }
    };
    if response.status_code >= 400 {
        return CookieCheckResult {
            valid: false,
            message: format!("校验请求返回 HTTP {}", response.status_code),
            logged_in_username: String::new(),
        };
    }
    let body = response.text;
    let final_url = response.final_url;
    let final_url_lower = final_url.to_lowercase();
    if final_url_lower.contains("/login") {
        return CookieCheckResult {
            valid: false,
            message: "Cookie 已失效（重定向到登录页）".to_owned(),
            logged_in_username: String::new(),
        };
    }
    if !final_url_lower.contains("/settings/security")
        && !final_url_lower.contains("/user/security")
    {
        return CookieCheckResult {
            valid: false,
            message: format!("Cookie 可能已失效（页面被重定向至 {final_url}）"),
            logged_in_username: String::new(),
        };
    }
    if looks_like_login_page(&body) {
        return CookieCheckResult {
            valid: false,
            message: "Cookie 已失效（页面要求重新登录）".to_owned(),
            logged_in_username: String::new(),
        };
    }
    if body.trim().is_empty() {
        return CookieCheckResult {
            valid: false,
            message: "校验响应为空，无法确认 Cookie 有效性".to_owned(),
            logged_in_username: String::new(),
        };
    }
    let detected_user = extract_pornhub_logged_in_username(&body);
    CookieCheckResult {
        valid: true,
        message: format_cookie_valid_message(&detected_user),
        logged_in_username: detected_user,
    }
}

pub async fn check_cookie_valid(
    cookie_str: &str,
    proxy_url: Option<&str>,
    timeout: f64,
) -> CookieCheckResult {
    check_cookie_valid_with(
        cookie_str,
        proxy_url,
        timeout,
        &CookieOpsDeps::default(),
        None,
    )
    .await
}

/// Validate a PornHub cookie using injected dependencies.
pub async fn check_cookie_valid_with_deps(
    cookie_str: &str,
    proxy_url: Option<&str>,
    timeout: f64,
    deps: &CookieOpsDeps,
) -> CookieCheckResult {
    check_cookie_valid_with(cookie_str, proxy_url, timeout, deps, None).await
}

/// Validate a PornHub cookie while honoring a task cancellation flag.
pub async fn check_cookie_valid_with_deps_cancel(
    cookie_str: &str,
    proxy_url: Option<&str>,
    timeout: f64,
    deps: &CookieOpsDeps,
    cancel: &CancelFlag,
) -> CookieCheckResult {
    check_cookie_valid_with(cookie_str, proxy_url, timeout, deps, Some(cancel)).await
}

/// Validate an xHamster cookie using injected dependencies.
pub async fn check_xhamster_cookie_valid_with_deps(
    cookie_str: &str,
    proxy_url: Option<&str>,
    timeout: f64,
    deps: &CookieOpsDeps,
) -> (bool, String, String) {
    check_xhamster_cookie_valid_with_deps_cancel(cookie_str, proxy_url, timeout, deps, None).await
}

/// Validate an xHamster cookie while honoring an optional task cancellation flag.
pub async fn check_xhamster_cookie_valid_with_deps_cancel(
    cookie_str: &str,
    proxy_url: Option<&str>,
    timeout: f64,
    deps: &CookieOpsDeps,
    cancel: Option<&CancelFlag>,
) -> (bool, String, String) {
    if parse_cookie_string(Some(cookie_str)).is_empty() {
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
    if let Some(transport) = &deps.transport {
        config = config.transport(transport.clone());
    }
    if let Some(cancel) = cancel {
        config = config.cancel(cancel.clone());
    }
    let ctx = match TaskHttpContext::new(config) {
        Ok(ctx) => ctx,
        Err(err) => {
            return (false, format!("Cookie 校验失败: {err}"), String::new());
        }
    };
    check_xhamster_cookie_valid_with_context(&ctx, timeout).await
}

async fn finish_ph_login(
    ctx: &TaskHttpContext,
    proxy_url: Option<&str>,
    timeout: f64,
    logged_in_username: &str,
    deps: &CookieOpsDeps,
    cancel: Option<&CancelFlag>,
) -> LoginResult {
    let cookie_str = ctx.cookie_string(true);
    if cookie_str.is_empty() {
        return LoginResult::failure("PornHub 登录未返回任何 Cookie");
    }
    let verify = check_cookie_valid_with(&cookie_str, proxy_url, timeout, deps, cancel).await;
    if !verify.valid {
        return LoginResult::failure(format!("PornHub 登录后校验失败: {}", verify.message));
    }
    let resolved_user = if !logged_in_username.is_empty() {
        logged_in_username
    } else {
        &verify.logged_in_username
    }
    .trim()
    .to_owned();
    LoginResult {
        success: true,
        cookie_str,
        logged_in_username: resolved_user.clone(),
        message: format_login_success_message("PornHub", &resolved_user),
    }
}

fn captcha_options(
    options: &LoginOptions,
    task_type: &str,
    cancel: CancelFlag,
    emit: &LogCallback,
) -> SolveRecaptchaOptions {
    let api_base = options.deps.yescaptcha_api_base.clone().unwrap_or_else(|| {
        if options.yescaptcha_api_base.trim().is_empty() {
            DEFAULT_API_BASE.to_owned()
        } else {
            options.yescaptcha_api_base.clone()
        }
    });
    SolveRecaptchaOptions {
        api_base,
        task_type: task_type.to_owned(),
        timeout: options.yescaptcha_timeout_seconds,
        poll_interval: options
            .deps
            .captcha_poll_interval
            .unwrap_or(captcha::MAX_POLL_SECONDS),
        proxy: options.proxy_url.clone(),
        page_action: None,
        cancel: Some(cancel),
        on_log: Some(emit.clone()),
        poster: options.deps.captcha_poster.clone(),
    }
}

async fn ph_login_with_captcha(
    ctx: &TaskHttpContext,
    config: &LoginPageConfig,
    username: &str,
    password: &str,
    options: &LoginOptions,
    emit: &LogCallback,
) -> LoginResult {
    let page_options = FetchOptions::get()
        .timeout_secs(options.timeout)
        .max_retries(1)
        .log_label("登录页");
    let page_resp = match ctx.fetch_with_pow(PORNHUB_LOGIN_URL, page_options).await {
        Err(err) => {
            if ctx.is_cancelled() {
                return LoginResult::failure("自动登录已取消");
            }
            return LoginResult::failure(format!(
                "访问登录页失败: {}",
                error_or_request_failed(Some(err.message()))
            ));
        }
        Ok(response) => response,
    };
    if page_resp.status_code >= 400 {
        return LoginResult::failure(format!("访问登录页失败 (HTTP {})", page_resp.status_code));
    }
    let fresh_config = extract_login_config(&page_resp.text);
    let page_url = if page_resp.final_url.is_empty() {
        PORNHUB_LOGIN_URL.to_owned()
    } else {
        page_resp.final_url
    };
    let sitekey = if !fresh_config.sitekey.is_empty() {
        fresh_config.sitekey.clone()
    } else if !config.sitekey.is_empty() {
        config.sitekey.clone()
    } else {
        PORNHUB_DEFAULT_SITEKEY.to_owned()
    };
    if options.yescaptcha_timeout_seconds < 240.0 {
        emit(
            "WARNING",
            &format!(
                "YesCaptcha 解题超时为 {} 秒；PornHub 企业版验证码通常需要 2-3 分钟，建议在设置中提高到 300 秒。",
                options.yescaptcha_timeout_seconds as i64
            ),
        );
    }
    let task_type = if options.yescaptcha_task_type.trim().is_empty() {
        captcha::DEFAULT_TASK_TYPE.to_owned()
    } else {
        options.yescaptcha_task_type.clone()
    };
    // Preserve the exact supported/fallback behavior of solve_recaptcha.
    emit(
        "INFO",
        &format!("触发人机验证（reCAPTCHA），正在调用 YesCaptcha（{task_type}）..."),
    );
    let solve_options = captcha_options(options, &task_type, ctx.cancel_flag(), emit);
    let solution = match captcha::solve_recaptcha_v2(
        &options.yescaptcha_client_key,
        &page_url,
        &sitekey,
        solve_options,
    )
    .await
    {
        Ok(solution) => solution,
        Err(err) => {
            if err.code == ERROR_CANCELLED || ctx.is_cancelled() {
                return LoginResult::failure("自动登录已取消");
            }
            return LoginResult::failure(format!("YesCaptcha 解题失败: {err}"));
        }
    };

    emit("INFO", "已获取验证码 token，正在重新提交登录...");
    let (auth_resp, auth_err, data) = submit_login(
        ctx,
        &fresh_config,
        username,
        password,
        options.timeout,
        &solution.token,
        &page_url,
    )
    .await;
    if ctx.is_cancelled() {
        return LoginResult::failure("自动登录已取消");
    }
    let Some(auth_resp) = auth_resp else {
        return LoginResult::failure(format!(
            "验证码已通过，但重新登录失败: {}",
            error_or_request_failed(auth_err)
        ));
    };
    if auth_resp.status_code >= 400 {
        return LoginResult::failure(format!(
            "验证码已通过，但登录请求返回 HTTP {}",
            auth_resp.status_code
        ));
    }
    if let Some(data) = data {
        if is_auth_json_success(&data) {
            let logged_in_user = truthy_string(data.get("username"))
                .unwrap_or_default()
                .trim()
                .to_owned();
            return finish_ph_login(
                ctx,
                options.proxy_url.as_deref(),
                options.timeout,
                &logged_in_user,
                &options.deps,
                options.cancel.as_ref(),
            )
            .await;
        }
        if is_captcha_required(&data) {
            return LoginResult::failure(
                "YesCaptcha 已提交 token，但 PornHub 仍要求人机验证。可尝试在设置中切换 YesCaptcha 任务类型，或手动粘贴浏览器 Cookie。",
            );
        }
        let message = auth_message(&data);
        let message = if message.is_empty() {
            "认证失败".to_owned()
        } else {
            message
        };
        return LoginResult::failure(format!(
            "验证码已通过，但 {}",
            friendly_auth_failure(&message)
        ));
    }
    if auth_resp.final_url.to_lowercase().contains("login") {
        return LoginResult::failure(
            "YesCaptcha token 已提交，但 PornHub 仍跳回登录页。请检查账号密码，或手动粘贴浏览器 Cookie。",
        );
    }
    LoginResult::failure(format!(
        "验证码已通过，但登录响应异常: {}",
        truncate_chars(&auth_resp.text, 200)
    ))
}

async fn ph_login_once(
    username: &str,
    password: &str,
    options: &LoginOptions,
    cancel_event: CancelFlag,
    on_log: Option<LogCallback>,
) -> LoginResult {
    let emit = make_site_logger("PornHub", on_log);
    async fn run(
        username: &str,
        password: &str,
        options: &LoginOptions,
        cancel_event: CancelFlag,
        emit: &LogCallback,
    ) -> LoginResult {
        if cancel_event.is_cancelled() {
            return LoginResult::failure("自动登录已取消");
        }
        emit("INFO", "开始登录，正在加载登录页...");
        let mut config = TaskHttpClientConfig::default()
            .site("pornhub")
            .cookie_str("")
            .concurrency(1)
            .timeout_secs(options.timeout)
            .max_retries(1)
            .retry_delay_base(1.0)
            .retry_delay_max(2.0)
            .cancel(cancel_event.clone());
        if let Some(proxy) = options
            .proxy_url
            .as_deref()
            .map(str::trim)
            .filter(|value| !value.is_empty())
        {
            config = config.proxy_url(proxy.to_owned());
        }
        if let Some(transport) = &options.deps.transport {
            config = config.transport(transport.clone());
        }
        let emit_ctx = emit.clone();
        config = config.on_log(move |level, message| emit_ctx(level, message));
        let ctx = match TaskHttpContext::new(config) {
            Ok(ctx) => ctx,
            Err(err) => return LoginResult::failure(format!("自动登录异常: {err}")),
        };
        let page_options = FetchOptions::get()
            .timeout_secs(options.timeout)
            .max_retries(1)
            .log_label("登录页");
        let page_resp = match ctx.fetch_with_pow(PORNHUB_LOGIN_URL, page_options).await {
            Ok(response) => response,
            Err(err) => {
                if err.is_cancelled() || ctx.is_cancelled() {
                    return LoginResult::failure("自动登录已取消");
                }
                let message = err.message();
                return LoginResult::failure(format!(
                    "访问登录页失败: {}",
                    error_or_request_failed(Some(message))
                ));
            }
        };
        if page_resp.status_code >= 400 {
            return LoginResult::failure(format!(
                "访问登录页失败 (HTTP {})",
                page_resp.status_code
            ));
        }
        let config = extract_login_config(&page_resp.text);
        let page_url = if page_resp.final_url.is_empty() {
            PORNHUB_LOGIN_URL.to_owned()
        } else {
            page_resp.final_url
        };
        emit(
            "INFO",
            &format!(
                "登录页已加载（reCAPTCHA sitekey: {}），正在提交凭据...",
                if config.sitekey.is_empty() {
                    "未找到"
                } else {
                    "已获取"
                }
            ),
        );
        let (auth_resp, auth_err, data) = submit_login(
            &ctx,
            &config,
            username,
            password,
            options.timeout,
            "",
            &page_url,
        )
        .await;
        if ctx.is_cancelled() {
            return LoginResult::failure("自动登录已取消");
        }
        let Some(auth_resp) = auth_resp else {
            return LoginResult::failure(format!(
                "自动登录失败: {}",
                error_or_request_failed(auth_err)
            ));
        };
        if auth_resp.status_code >= 400 {
            return LoginResult::failure(format!("登录请求返回 HTTP {}", auth_resp.status_code));
        }
        if let Some(data) = data {
            if is_auth_json_success(&data) {
                let logged_in_user = truthy_string(data.get("username"))
                    .unwrap_or_default()
                    .trim()
                    .to_owned();
                return finish_ph_login(
                    &ctx,
                    options.proxy_url.as_deref(),
                    options.timeout,
                    &logged_in_user,
                    &options.deps,
                    options.cancel.as_ref(),
                )
                .await;
            }
            if is_captcha_required(&data) {
                if !options.yescaptcha_enabled || options.yescaptcha_client_key.trim().is_empty() {
                    return LoginResult::failure(
                        "登录需要人机验证（reCAPTCHA）。请在【系统设置 → Cookie 与账号】启用 YesCaptcha 并填写 ClientKey 后重试。",
                    );
                }
                return ph_login_with_captcha(&ctx, &config, username, password, options, emit)
                    .await;
            }
            let message = auth_message(&data);
            let message = if message.is_empty() {
                "认证失败".to_owned()
            } else {
                message
            };
            return LoginResult::failure(format!(
                "登录被拒绝: {}",
                friendly_auth_failure(&message)
            ));
        }
        let body_lower = auth_resp.text.to_lowercase();
        if body_lower.contains("captcha") || body_lower.contains("recaptcha") {
            if !options.yescaptcha_enabled || options.yescaptcha_client_key.trim().is_empty() {
                return LoginResult::failure(
                    "登录需要人机验证（reCAPTCHA）。请在【系统设置 → Cookie 与账号】启用 YesCaptcha 并填写 ClientKey 后重试。",
                );
            }
            return ph_login_with_captcha(&ctx, &config, username, password, options, emit).await;
        }
        if auth_resp.final_url.to_lowercase().contains("login") {
            return LoginResult::failure(
                "自动登录失败，登录页未返回可解析的结果。请在设置中手动粘贴浏览器 Cookie。",
            );
        }
        LoginResult::failure(format!(
            "自动登录失败，响应异常: {}",
            truncate_chars(&auth_resp.text, 200)
        ))
    }
    let result = run(username, password, options, cancel_event, &emit).await;
    log_login_outcome(&emit, result)
}

// ---------------------------------------------------------------------------
// Single-flight login deduplication
// ---------------------------------------------------------------------------

type LoginFactoryFuture = Pin<Box<dyn Future<Output = LoginResult> + Send>>;
type LoginFactory = Arc<dyn Fn(CancelFlag, LogCallback) -> LoginFactoryFuture + Send + Sync>;

struct InflightLogin {
    cancel: CancelFlag,
    log_listeners: Mutex<Vec<LogCallback>>,
    success_callbacks: Mutex<Vec<SuccessCallback>>,
    done_tx: watch::Sender<Option<LoginResult>>,
    done_rx: watch::Receiver<Option<LoginResult>>,
    task: Mutex<Option<JoinHandle<()>>>,
    waiters: AtomicUsize,
    finished: AtomicBool,
}

impl InflightLogin {
    fn emit_raw(&self, level: &str, message: &str) {
        let listeners = self
            .log_listeners
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone();
        for callback in listeners {
            let _ = std::panic::catch_unwind(AssertUnwindSafe(|| callback(level, message)));
        }
    }
}

static INFLIGHT_LOGINS: LazyLock<Mutex<HashMap<String, Arc<InflightLogin>>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

fn dedup_key(site_key: &str, username: &str, password: &str, proxy_url: Option<&str>) -> String {
    let payload = json!([password, proxy_url]);
    let serialized = serde_json::to_string(&payload).unwrap_or_default();
    let digest = Sha256::digest(serialized.as_bytes());
    format!(
        "{site_key}:{}:{}",
        username.trim().to_lowercase(),
        hex::encode(digest)
    )
}

fn panic_message(payload: Box<dyn std::any::Any + Send>) -> String {
    if let Some(message) = payload.downcast_ref::<&str>() {
        (*message).to_owned()
    } else if let Some(message) = payload.downcast_ref::<String>() {
        message.clone()
    } else {
        "panic".to_owned()
    }
}

async fn run_deduped_login(
    key: String,
    site_label: &str,
    factory: LoginFactory,
    on_log: Option<LogCallback>,
    cancel_event: Option<CancelFlag>,
    on_success: Option<SuccessCallback>,
) -> LoginResult {
    if cancel_event.as_ref().is_some_and(CancelFlag::is_cancelled) {
        return LoginResult::failure("自动登录已取消");
    }
    let emit = make_site_logger(site_label, on_log.clone());
    let (existing, reused) = {
        let mut map = INFLIGHT_LOGINS
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let reusable = map.get(&key).and_then(|entry| {
            if !entry.finished.load(Ordering::SeqCst) && !entry.cancel.is_cancelled() {
                Some(entry.clone())
            } else {
                None
            }
        });
        match reusable {
            Some(entry) => {
                entry.waiters.fetch_add(1, Ordering::SeqCst);
                if let Some(listener) = &on_log {
                    entry
                        .log_listeners
                        .lock()
                        .unwrap_or_else(|poisoned| poisoned.into_inner())
                        .push(listener.clone());
                }
                if let Some(callback) = &on_success {
                    entry
                        .success_callbacks
                        .lock()
                        .unwrap_or_else(|poisoned| poisoned.into_inner())
                        .push(callback.clone());
                }
                (entry, true)
            }
            None => {
                let (done_tx, done_rx) = watch::channel(None);
                let entry = Arc::new(InflightLogin {
                    cancel: CancelFlag::new(),
                    log_listeners: Mutex::new(Vec::new()),
                    success_callbacks: Mutex::new(Vec::new()),
                    done_tx,
                    done_rx,
                    task: Mutex::new(None),
                    waiters: AtomicUsize::new(1),
                    finished: AtomicBool::new(false),
                });
                if let Some(listener) = &on_log {
                    entry
                        .log_listeners
                        .lock()
                        .unwrap_or_else(|poisoned| poisoned.into_inner())
                        .push(listener.clone());
                }
                if let Some(callback) = &on_success {
                    entry
                        .success_callbacks
                        .lock()
                        .unwrap_or_else(|poisoned| poisoned.into_inner())
                        .push(callback.clone());
                }
                map.insert(key.clone(), entry.clone());
                let entry_task = entry.clone();
                let key_task = key.clone();
                let factory = factory.clone();
                let shared_cancel = entry.cancel.clone();
                let emitter: LogCallback = {
                    let entry = entry.clone();
                    Arc::new(move |level, message| entry.emit_raw(level, message))
                };
                let future = factory(shared_cancel, emitter);
                let handle = tokio::spawn(async move {
                    let result = AssertUnwindSafe(future)
                        .catch_unwind()
                        .await
                        .unwrap_or_else(|payload| {
                            LoginResult::failure(format!(
                                "登录任务异常: {}",
                                panic_message(payload)
                            ))
                        });
                    if result.success && !result.cookie_str.is_empty() {
                        let callbacks = entry_task
                            .success_callbacks
                            .lock()
                            .unwrap_or_else(|poisoned| poisoned.into_inner())
                            .clone();
                        for callback in callbacks {
                            let worked = AssertUnwindSafe(callback(result.clone()))
                                .catch_unwind()
                                .await;
                            let _ = worked;
                        }
                    }
                    entry_task.finished.store(true, Ordering::SeqCst);
                    let _ = entry_task.done_tx.send(Some(result));
                    let mut map = INFLIGHT_LOGINS
                        .lock()
                        .unwrap_or_else(|poisoned| poisoned.into_inner());
                    if map
                        .get(&key_task)
                        .is_some_and(|current| Arc::ptr_eq(current, &entry_task))
                    {
                        map.remove(&key_task);
                    }
                });
                {
                    let mut task = entry
                        .task
                        .lock()
                        .unwrap_or_else(|poisoned| poisoned.into_inner());
                    *task = Some(handle);
                }
                (entry, false)
            }
        }
    };
    if reused {
        emit("INFO", "检测到已有正在进行的登录任务，复用本次结果...");
    }

    let result = {
        let mut done_rx = existing.done_rx.clone();
        loop {
            if let Some(result) = done_rx.borrow().clone() {
                break result;
            }
            if cancel_event.as_ref().is_some_and(CancelFlag::is_cancelled) {
                break LoginResult::failure("自动登录已取消");
            }
            tokio::select! {
                changed = done_rx.changed() => {
                    if changed.is_err() {
                        if let Some(result) = done_rx.borrow().clone() {
                            break result;
                        }
                        break LoginResult::failure("自动登录已取消");
                    }
                }
                _ = tokio::time::sleep(Duration::from_millis(25)) => {}
            }
        }
    };

    if let Some(listener) = &on_log {
        let mut listeners = existing
            .log_listeners
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Some(index) = listeners
            .iter()
            .position(|candidate| Arc::ptr_eq(candidate, listener))
        {
            listeners.remove(index);
        }
    }
    let previous = existing.waiters.fetch_sub(1, Ordering::SeqCst);
    let remaining = previous.saturating_sub(1);
    if remaining == 0 && !existing.finished.load(Ordering::SeqCst) {
        existing.cancel.cancel();
        {
            let mut map = INFLIGHT_LOGINS
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            if map
                .get(&key)
                .is_some_and(|current| Arc::ptr_eq(current, &existing))
            {
                map.remove(&key);
            }
        }
        let handle = existing
            .task
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .take();
        if let Some(mut handle) = handle {
            match tokio::time::timeout(Duration::from_secs(1), &mut handle).await {
                Ok(_) => {}
                Err(_) => {
                    handle.abort();
                    let _ = handle.await;
                }
            }
        }
    }
    result
}

/// PornHub auto-login with PoW, YesCaptcha, and 2FA/error classification.
pub async fn login_and_get_cookies(
    username: &str,
    password: &str,
    options: LoginOptions,
) -> LoginResult {
    let emit = make_site_logger("PornHub", options.on_log.clone());
    if username.trim().is_empty() || password.trim().is_empty() {
        return log_login_outcome(&emit, LoginResult::failure("未配置 PornHub 账号或密码"));
    }
    let key = dedup_key("pornhub", username, password, options.proxy_url.as_deref());
    let factory: LoginFactory = {
        let username = username.to_owned();
        let password = password.to_owned();
        let options = options.clone();
        Arc::new(move |shared_cancel, shared_log| {
            let username = username.clone();
            let password = password.clone();
            let options = options.clone();
            Box::pin(async move {
                ph_login_once(
                    &username,
                    &password,
                    &options,
                    shared_cancel,
                    Some(shared_log),
                )
                .await
            })
        })
    };
    run_deduped_login(
        key,
        "PornHub",
        factory,
        options.on_log,
        options.cancel,
        options.on_success,
    )
    .await
}

// ---------------------------------------------------------------------------
// xHamster login
// ---------------------------------------------------------------------------

fn extract_xhamster_login_error(data: Option<&Value>) -> String {
    let Some(Value::Object(data)) = data else {
        return String::new();
    };
    let extras = data.get("extras").and_then(Value::as_object);
    let mut containers: Vec<&Map<String, Value>> = Vec::new();
    if let Some(extras) = extras {
        containers.push(extras);
    }
    containers.push(data);
    for box_map in containers {
        for key in [
            "error",
            "errors",
            "message",
            "errorMessage",
            "errorDescription",
        ] {
            let Some(value) = box_map.get(key) else {
                continue;
            };
            match value {
                Value::String(text) if !text.trim().is_empty() => {
                    return text.trim().to_owned();
                }
                Value::Object(map) => {
                    let parts: Vec<String> = map
                        .values()
                        .filter(|value| python_truthy(value))
                        .map(|value| python_str_value(value).trim().to_owned())
                        .collect();
                    if !parts.is_empty() {
                        return parts.join("; ");
                    }
                }
                Value::Array(items) => {
                    let parts: Vec<String> = items
                        .iter()
                        .filter(|value| python_truthy(value))
                        .map(|value| python_str_value(value).trim().to_owned())
                        .collect();
                    if !parts.is_empty() {
                        return parts.join("; ");
                    }
                }
                _ => {}
            }
        }
    }
    String::new()
}

pub fn friendly_xhamster_auth_failure(message: &str) -> String {
    let lower = message.to_lowercase();
    if lower.contains("invalid login")
        || lower.contains("invalid password")
        || lower.contains("wrong password")
    {
        return format!("xHamster 账号或密码错误 ({message})。请检查凭据，或切换到粘贴 Cookie。");
    }
    if lower.contains("too many")
        || lower.contains("blocked")
        || lower.contains("locked")
        || lower.contains("limit")
    {
        return format!(
            "xHamster 登录尝试过于频繁或被暂时限制 ({message})，请稍后再试或粘贴浏览器 Cookie。"
        );
    }
    if lower.contains("captcha") || lower.contains("recaptcha") || lower.contains("robot") {
        return format!("xHamster 要求人机验证 ({message})，请稍后重试或切换到粘贴浏览器 Cookie。");
    }
    if message.is_empty() {
        "xHamster 认证失败".to_owned()
    } else {
        message.to_owned()
    }
}

pub fn extract_xhamster_v2_key(html: &str) -> String {
    XH_RECAPTCHA_V2_KEY_RE
        .captures(html)
        .map(|captures| captures[1].trim().to_owned())
        .unwrap_or_default()
}

pub fn parse_xhamster_response(text: &str) -> Option<Map<String, Value>> {
    let parsed: Value = serde_json::from_str(text).ok()?;
    let parsed = match parsed {
        Value::Array(mut items) => {
            if items.is_empty() {
                return None;
            }
            items.remove(0)
        }
        other => other,
    };
    match parsed {
        Value::Object(map) => Some(map),
        _ => None,
    }
}

fn xhamster_extras(data: Option<&Value>) -> Map<String, Value> {
    data.and_then(Value::as_object)
        .and_then(|map| map.get("extras"))
        .and_then(Value::as_object)
        .cloned()
        .unwrap_or_default()
}

pub fn xhamster_login_succeeded(data: Option<&Value>) -> bool {
    match xhamster_extras(data).get("result") {
        Some(Value::String(text)) => {
            matches!(text.trim().to_lowercase().as_str(), "1" | "true" | "yes")
        }
        Some(Value::Bool(true)) => true,
        _ => false,
    }
}

pub fn xhamster_captcha_required(data: Option<&Value>) -> bool {
    match xhamster_extras(data).get("showCaptcha") {
        Some(Value::String(text)) => {
            matches!(text.trim().to_lowercase().as_str(), "1" | "true" | "yes")
        }
        Some(value) => python_truthy(value),
        None => false,
    }
}

pub fn xhamster_captcha_rejected(data: Option<&Value>) -> bool {
    let message = extract_xhamster_login_error(data).to_lowercase();
    message.contains("recaptcha") || message.contains("captcha")
}

pub fn xhamster_login_payload(username: &str, password: &str, page_url: &str) -> String {
    let username = serde_json::to_string(username.trim()).unwrap_or_else(|_| "\"\"".to_owned());
    let password = serde_json::to_string(password).unwrap_or_else(|_| "\"\"".to_owned());
    let redirect = serde_json::to_string(page_url).unwrap_or_else(|_| "\"\"".to_owned());
    format!(
        "{{\"username\":{username},\"password\":{password},\"remember\":1,\"redirectURL\":{redirect},\"pageType\":null,\"source\":null,\"isSubscribedToUpdates\":null}}"
    )
}

pub fn xhamster_login_url(api_url: &str, captcha_token: &str, captcha_version: &str) -> String {
    if captcha_token.is_empty() {
        return api_url.to_owned();
    }
    let mut serializer = url::form_urlencoded::Serializer::new(String::new());
    serializer.append_pair("g-recaptcha-response", captcha_token);
    if !captcha_version.is_empty() {
        serializer.append_pair("g-recaptcha-version", captcha_version);
    }
    let separator = if api_url.contains('?') { '&' } else { '?' };
    format!("{api_url}{separator}{}", serializer.finish())
}

fn xhamster_login_failure(data: Option<&Value>, status_code: u16, text: &str) -> LoginResult {
    let err_msg = extract_xhamster_login_error(data);
    if !err_msg.is_empty() {
        return LoginResult::failure(format!(
            "xHamster 登录被拒绝: {}",
            friendly_xhamster_auth_failure(&err_msg)
        ));
    }
    if status_code == 403 {
        return LoginResult::failure(
            "xHamster 登录被拒 (HTTP 403，可能触发 CSRF 或风控校验)，请稍后重试或粘贴浏览器 Cookie。",
        );
    }
    if status_code >= 400 {
        return LoginResult::failure(format!("xHamster 登录请求返回 HTTP {status_code}"));
    }
    LoginResult::failure(format!(
        "xHamster 自动登录失败，响应异常: {}",
        truncate_chars(text, 200)
    ))
}

#[allow(clippy::too_many_arguments)]
async fn xh_submit(
    ctx: &TaskHttpContext,
    api_url: &str,
    page_url: &str,
    origin: &str,
    csrf_token: &str,
    username: &str,
    password: &str,
    timeout: f64,
    captcha_token: &str,
    captcha_version: &str,
) -> (Option<PowFetchResult>, Option<String>) {
    let url = xhamster_login_url(api_url, captcha_token, captcha_version);
    let payload = xhamster_login_payload(username, password, page_url);
    let options = FetchOptions::post()
        .header("X-CSRF-Token", csrf_token)
        .header("X-Requested-With", "XMLHttpRequest")
        .header("Content-Type", "text/plain;charset=UTF-8")
        .header("Origin", origin)
        .header("Referer", page_url)
        .header("Accept", "*/*")
        .body_text(payload)
        .timeout_secs(timeout)
        .max_retries(1)
        .log_label("登录提交");
    match ctx.fetch_with_pow(&url, options).await {
        Err(err) => (None, Some(err.message())),
        Ok(response) => (Some(response), None),
    }
}

async fn xh_finish_login(
    ctx: &TaskHttpContext,
    username: &str,
    options: &LoginOptions,
) -> LoginResult {
    let cookie_str = ctx.cookie_string(true);
    if cookie_str.is_empty() {
        return LoginResult::failure("xHamster 登录未返回任何 Cookie");
    }
    let (valid, verify_msg, logged_in_user) = check_xhamster_cookie_valid_with_deps_cancel(
        &cookie_str,
        options.proxy_url.as_deref(),
        options.timeout,
        &options.deps,
        options.cancel.as_ref(),
    )
    .await;
    if !valid {
        return LoginResult::failure(format!("xHamster 登录后校验失败: {verify_msg}"));
    }
    let resolved_user = if !logged_in_user.is_empty() {
        logged_in_user
    } else {
        username.to_owned()
    }
    .trim()
    .to_owned();
    LoginResult {
        success: true,
        cookie_str,
        logged_in_username: resolved_user.clone(),
        message: format_login_success_message("xHamster", &resolved_user),
    }
}

async fn xh_login_once(
    username: &str,
    password: &str,
    options: &LoginOptions,
    cancel_event: CancelFlag,
    on_log: Option<LogCallback>,
) -> LoginResult {
    let emit = make_site_logger("xHamster", on_log);
    async fn run(
        username: &str,
        password: &str,
        options: &LoginOptions,
        cancel_event: CancelFlag,
        emit: &LogCallback,
    ) -> LoginResult {
        if cancel_event.is_cancelled() {
            return LoginResult::failure("xHamster 自动登录已取消");
        }
        emit("INFO", "开始登录，正在加载登录页...");
        let mut config = TaskHttpClientConfig::default()
            .site("xhamster")
            .cookie_str(format!("x_csrf_token={XHAMSTER_DEFAULT_CSRF}"))
            .concurrency(1)
            .timeout_secs(options.timeout)
            .max_retries(1)
            .retry_delay_base(1.0)
            .retry_delay_max(2.0)
            .cancel(cancel_event.clone());
        if let Some(proxy) = options
            .proxy_url
            .as_deref()
            .map(str::trim)
            .filter(|value| !value.is_empty())
        {
            config = config.proxy_url(proxy.to_owned());
        }
        if let Some(transport) = &options.deps.transport {
            config = config.transport(transport.clone());
        }
        let emit_ctx = emit.clone();
        config = config.on_log(move |level, message| emit_ctx(level, message));
        let ctx = match TaskHttpContext::new(config) {
            Ok(ctx) => ctx,
            Err(err) => return LoginResult::failure(format!("xHamster 自动登录异常: {err}")),
        };
        let page_options = FetchOptions::get()
            .header("Referer", "https://xhamster.com/")
            .timeout_secs(options.timeout)
            .max_retries(1)
            .log_label("登录页");
        let page_resp = match ctx.fetch_with_pow(XHAMSTER_LOGIN_URL, page_options).await {
            Ok(response) => response,
            Err(err) => {
                if err.is_cancelled() || ctx.is_cancelled() {
                    return LoginResult::failure("xHamster 自动登录已取消");
                }
                let message = err.message();
                return LoginResult::failure(format!(
                    "访问 xHamster 登录页失败: {}",
                    error_or_request_failed(Some(message))
                ));
            }
        };
        if page_resp.status_code >= 400 {
            return LoginResult::failure(format!(
                "访问 xHamster 登录页失败 (HTTP {})",
                page_resp.status_code
            ));
        }
        let cookie_string = ctx.cookie_string(true);
        let cookies = parse_cookie_string(Some(&cookie_string));
        let csrf_token = cookies
            .get("x_csrf_token")
            .map(|value| value.trim().to_owned())
            .filter(|value| !value.is_empty())
            .unwrap_or_else(|| XHAMSTER_DEFAULT_CSRF.to_owned());
        let page_url = if page_resp.final_url.is_empty() {
            XHAMSTER_LOGIN_URL.to_owned()
        } else {
            page_resp.final_url
        };
        let origin = origin_from_url(&page_url, "xhamster.com");
        let api_url = urljoin(&origin, "/api/front/user/login");
        let page_v2_key = extract_xhamster_v2_key(&page_resp.text);

        emit(
            "INFO",
            &format!(
                "登录页已加载（reCAPTCHA sitekey: {}），正在提交凭据...",
                if page_v2_key.is_empty() {
                    "未找到"
                } else {
                    "已获取"
                }
            ),
        );
        let (auth_resp, auth_err) = xh_submit(
            &ctx,
            &api_url,
            &page_url,
            &origin,
            &csrf_token,
            username,
            password,
            options.timeout,
            "",
            "",
        )
        .await;
        if ctx.is_cancelled() {
            return LoginResult::failure("xHamster 自动登录已取消");
        }
        let Some(auth_resp) = auth_resp else {
            return LoginResult::failure(format!(
                "xHamster 自动登录失败: {}",
                error_or_request_failed(auth_err)
            ));
        };
        let data_value = parse_xhamster_response(&auth_resp.text).map(Value::Object);
        if xhamster_login_succeeded(data_value.as_ref()) {
            return xh_finish_login(&ctx, username, options).await;
        }
        if xhamster_captcha_required(data_value.as_ref()) {
            if !options.yescaptcha_enabled || options.yescaptcha_client_key.trim().is_empty() {
                return LoginResult::failure(
                    "xHamster 登录要求人机验证（reCAPTCHA v2）。请在【系统设置 → Cookie 与账号】中启用 YesCaptcha 并填写 ClientKey，或改为粘贴浏览器 Cookie。",
                );
            }
            let v2_key = if !page_v2_key.is_empty() {
                page_v2_key.clone()
            } else {
                XHAMSTER_RECAPTCHA_V2_KEY.to_owned()
            };
            let xh_task_type = if XHAMSTER_CAPTCHA_V2_TASK_TYPES
                .contains(&options.yescaptcha_task_type.as_str())
            {
                options.yescaptcha_task_type.clone()
            } else {
                XHAMSTER_DEFAULT_CAPTCHA_V2_TASK_TYPE.to_owned()
            };
            emit(
                "INFO",
                &format!("触发人机验证（reCAPTCHA），正在调用 YesCaptcha（{xh_task_type}）..."),
            );
            let solve_options = captcha_options(options, &xh_task_type, ctx.cancel_flag(), emit);
            let solution: CaptchaSolution = match captcha::solve_recaptcha(
                &options.yescaptcha_client_key,
                &page_url,
                &v2_key,
                solve_options,
            )
            .await
            {
                Ok(solution) => solution,
                Err(err) => {
                    if err.code == ERROR_CANCELLED || ctx.is_cancelled() {
                        return LoginResult::failure("xHamster 自动登录已取消");
                    }
                    return LoginResult::failure(format!(
                        "xHamster 登录需要人机验证，YesCaptcha 解题失败: {err}。请检查 YesCaptcha 配置/余额，或粘贴浏览器 Cookie。"
                    ));
                }
            };
            emit("INFO", "已获取验证码 token，正在重新提交登录...");
            let (retry_resp, retry_err) = xh_submit(
                &ctx,
                &api_url,
                &page_url,
                &origin,
                &csrf_token,
                username,
                password,
                options.timeout,
                &solution.token,
                "v2",
            )
            .await;
            if ctx.is_cancelled() {
                return LoginResult::failure("xHamster 自动登录已取消");
            }
            let Some(retry_resp) = retry_resp else {
                return LoginResult::failure(format!(
                    "验证码已通过，但 xHamster 登录请求失败: {}",
                    error_or_request_failed(retry_err)
                ));
            };
            let retry_value = parse_xhamster_response(&retry_resp.text).map(Value::Object);
            if xhamster_login_succeeded(retry_value.as_ref()) {
                return xh_finish_login(&ctx, username, options).await;
            }
            if xhamster_captcha_required(retry_value.as_ref())
                || xhamster_captcha_rejected(retry_value.as_ref())
            {
                return LoginResult::failure(
                    "xHamster 拒绝了 YesCaptcha v2 token。请在设置中切换另一个标准 v2 线路（NoCaptchaTaskProxyless / RecaptchaV2TaskProxyless）后重试，或粘贴浏览器 Cookie。",
                );
            }
            return xhamster_login_failure(
                retry_value.as_ref(),
                retry_resp.status_code,
                &retry_resp.text,
            );
        }
        xhamster_login_failure(data_value.as_ref(), auth_resp.status_code, &auth_resp.text)
    }
    let result = run(username, password, options, cancel_event, &emit).await;
    log_login_outcome(&emit, result)
}

/// Authenticate against `xhamster.com/api/front/user/login` and return verified cookies.
pub async fn login_xhamster_and_get_cookies(
    username: &str,
    password: &str,
    options: LoginOptions,
) -> LoginResult {
    let emit = make_site_logger("xHamster", options.on_log.clone());
    if username.trim().is_empty() || password.trim().is_empty() {
        return log_login_outcome(&emit, LoginResult::failure("未配置 xHamster 账号或密码"));
    }
    let key = dedup_key("xhamster", username, password, options.proxy_url.as_deref());
    let factory: LoginFactory = {
        let username = username.to_owned();
        let password = password.to_owned();
        let options = options.clone();
        Arc::new(move |shared_cancel, shared_log| {
            let username = username.clone();
            let password = password.clone();
            let options = options.clone();
            Box::pin(async move {
                xh_login_once(
                    &username,
                    &password,
                    &options,
                    shared_cancel,
                    Some(shared_log),
                )
                .await
            })
        })
    };
    run_deduped_login(
        key,
        "xHamster",
        factory,
        options.on_log,
        options.cancel,
        options.on_success,
    )
    .await
}
