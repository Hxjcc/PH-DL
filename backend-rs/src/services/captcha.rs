//! YesCaptcha API client used by the PornHub and xHamster auto-login flows.
//!
//! Semantic port of `backend/app/services/captcha.py`.

use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, LazyLock};
use std::time::{Duration, Instant};

use regex::Regex;
use serde_json::{Map, Value, json};
use wreq::redirect::Policy;

use crate::parsers::client::CancelFlag;

pub const DEFAULT_API_BASE: &str = "https://api.yescaptcha.com";
pub const DEFAULT_TASK_TYPE: &str = "RecaptchaV2EnterpriseTaskProxyless";
pub const SUPPORTED_TASK_TYPES: [&str; 9] = [
    "RecaptchaV2EnterpriseTaskProxyless",
    "NoCaptchaTaskProxyless",
    "RecaptchaV2TaskProxyless",
    "NoCaptchaTask",
    "RecaptchaV2EnterpriseTask",
    "RecaptchaV3TaskProxyless",
    "RecaptchaV3TaskProxylessM1",
    "RecaptchaV3EnterpriseTask",
    "RecaptchaV3EnterpriseTaskM1",
];
pub const MAX_POLL_SECONDS: f64 = 5.0;
pub const ERROR_CANCELLED: &str = "ERROR_CANCELLED";

static PROXY_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(
        r"(?i)\A(?P<scheme>https?|socks4|socks5)://(?:(?P<user>[^:@/]+)(?::(?P<pw>[^@/]*))?@)?(?P<host>[^:/]+):(?P<port>\d+)/?\z",
    )
    .expect("proxy regex")
});

/// A YesCaptcha request failed (bad key, no balance, timeout, ...).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CaptchaError {
    pub message: String,
    pub code: String,
}

impl CaptchaError {
    pub fn new(message: impl Into<String>, code: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            code: code.into(),
        }
    }

    pub fn cancelled() -> Self {
        Self::new("操作已取消", ERROR_CANCELLED)
    }
}

impl fmt::Display for CaptchaError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for CaptchaError {}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CaptchaSolution {
    pub token: String,
    pub task_id: String,
    pub task_type: String,
}

pub type LogCallback = Arc<dyn Fn(&str, &str) + Send + Sync>;

pub type CaptchaPostFuture = Pin<Box<dyn Future<Output = Result<Value, CaptchaError>> + Send>>;
/// Injectable replacement for `_post_json` used by unit/integration tests.
pub type CaptchaPoster = Arc<dyn Fn(String, Value, f64, String) -> CaptchaPostFuture + Send + Sync>;

#[derive(Clone)]
pub struct SolveRecaptchaOptions {
    pub api_base: String,
    pub task_type: String,
    pub timeout: f64,
    pub poll_interval: f64,
    pub proxy: Option<String>,
    pub page_action: Option<String>,
    pub cancel: Option<CancelFlag>,
    pub on_log: Option<LogCallback>,
    pub poster: Option<CaptchaPoster>,
}

impl Default for SolveRecaptchaOptions {
    fn default() -> Self {
        Self {
            api_base: DEFAULT_API_BASE.to_owned(),
            task_type: DEFAULT_TASK_TYPE.to_owned(),
            timeout: 300.0,
            poll_interval: MAX_POLL_SECONDS,
            proxy: None,
            page_action: None,
            cancel: None,
            on_log: None,
            poster: None,
        }
    }
}

pub fn normalize_api_base(api_base: Option<&str>) -> String {
    let base = api_base.unwrap_or("").trim().trim_end_matches('/');
    if base.is_empty() {
        return DEFAULT_API_BASE.to_owned();
    }
    let lower = base.to_ascii_lowercase();
    if lower.starts_with("http://") || lower.starts_with("https://") {
        base.to_owned()
    } else {
        format!("https://{base}")
    }
}

pub fn proxy_fields(proxy_url: Option<&str>) -> Map<String, Value> {
    let raw = proxy_url.unwrap_or("").trim();
    if raw.is_empty() {
        return Map::new();
    }
    let Some(captures) = PROXY_RE.captures(raw) else {
        return Map::new();
    };
    let scheme = captures
        .name("scheme")
        .map(|m| m.as_str().to_ascii_lowercase())
        .unwrap_or_default();
    let host = captures
        .name("host")
        .map(|m| m.as_str())
        .unwrap_or("")
        .to_owned();
    let port = captures
        .name("port")
        .and_then(|m| m.as_str().parse::<i64>().ok())
        .unwrap_or(0);
    let mut fields = Map::new();
    fields.insert("proxyType".to_owned(), Value::String(scheme));
    fields.insert("proxyAddress".to_owned(), Value::String(host));
    fields.insert("proxyPort".to_owned(), Value::from(port));
    if let Some(user) = captures.name("user") {
        fields.insert(
            "proxyLogin".to_owned(),
            Value::String(user.as_str().to_owned()),
        );
        let password = captures
            .name("pw")
            .map(|m| m.as_str().to_owned())
            .unwrap_or_default();
        fields.insert("proxyPassword".to_owned(), Value::String(password));
    }
    fields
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

fn truncated(text: &str, max_chars: usize) -> String {
    text.chars().take(max_chars).collect()
}

fn emit(on_log: Option<&LogCallback>, level: &str, message: &str) {
    if let Some(callback) = on_log {
        callback(level, message);
    }
}

fn check_api_error(data: &Map<String, Value>, client_key: &str) -> Result<(), CaptchaError> {
    let has_error = data.get("errorId").is_some_and(python_truthy);
    if !has_error {
        return Ok(());
    }
    let code = match data.get("errorCode") {
        Some(value) if python_truthy(value) => python_str_value(value),
        _ => "ERROR_UNKNOWN".to_owned(),
    };
    let mut description = match data.get("errorDescription") {
        Some(value) if python_truthy(value) => python_str_value(value),
        _ => "未知错误".to_owned(),
    };
    if !client_key.is_empty() {
        description = description.replace(client_key, "***");
    }
    Err(CaptchaError::new(format!("{code}: {description}"), code))
}

async fn post_json_default(
    url: &str,
    payload: &Value,
    timeout: f64,
    secret: &str,
) -> Result<Value, CaptchaError> {
    let effective_timeout = timeout.max(5.0);
    let timeout_duration = Duration::from_secs_f64(effective_timeout);
    let client = wreq::Client::builder()
        .no_proxy()
        .redirect(Policy::none())
        .timeout(timeout_duration)
        .connect_timeout(timeout_duration)
        .build()
        .map_err(|err| {
            CaptchaError::new(
                format!("连接 YesCaptcha 失败: {}", classify_client_error(&err)),
                "",
            )
        })?;
    let body = serde_json::to_vec(payload).unwrap_or_else(|_| b"{}".to_vec());
    let request = client
        .request(wreq::Method::POST, url)
        .header("Accept-Language", "zh-CN")
        .header("Content-Type", "application/json")
        .body(body);
    let response = match tokio::time::timeout(timeout_duration, request.send()).await {
        Err(_) => {
            return Err(CaptchaError::new("连接 YesCaptcha 失败: TimeoutError", ""));
        }
        Ok(Err(err)) => {
            return Err(CaptchaError::new(
                format!("连接 YesCaptcha 失败: {}", classify_client_error(&err)),
                "",
            ));
        }
        Ok(Ok(response)) => response,
    };
    let status = response.status();
    let text = match tokio::time::timeout(timeout_duration, response.text()).await {
        Err(_) => {
            return Err(CaptchaError::new("连接 YesCaptcha 失败: TimeoutError", ""));
        }
        Ok(Err(err)) => {
            return Err(CaptchaError::new(
                format!("连接 YesCaptcha 失败: {}", classify_client_error(&err)),
                "",
            ));
        }
        Ok(Ok(text)) => text,
    };
    let safe_text = if secret.is_empty() {
        text.clone()
    } else {
        text.replace(secret, "***")
    };
    if !(200..300).contains(&status.as_u16()) {
        return Err(CaptchaError::new(
            format!(
                "YesCaptcha HTTP {}: {}",
                status.as_u16(),
                truncated(&safe_text, 300)
            ),
            "",
        ));
    }
    let data: Value = serde_json::from_str(&text).map_err(|_| {
        CaptchaError::new(
            format!(
                "YesCaptcha 返回了无法解析的内容: {}",
                truncated(&safe_text, 300)
            ),
            "",
        )
    })?;
    if !data.is_object() {
        return Err(CaptchaError::new("YesCaptcha 返回格式异常", ""));
    }
    Ok(data)
}

fn classify_client_error(err: &wreq::Error) -> &'static str {
    if err.is_timeout() {
        "TimeoutError"
    } else {
        "ClientError"
    }
}

async fn post_json(
    url: String,
    payload: Value,
    timeout: f64,
    secret: &str,
    poster: Option<&CaptchaPoster>,
) -> Result<Map<String, Value>, CaptchaError> {
    let value = match poster {
        Some(poster) => poster(url, payload, timeout, secret.to_owned()).await?,
        None => post_json_default(&url, &payload, timeout, secret).await?,
    };
    match value {
        Value::Object(map) => Ok(map),
        _ => Err(CaptchaError::new("YesCaptcha 返回格式异常", "")),
    }
}

async fn sleep_cancellable(duration: f64, cancel: Option<&CancelFlag>) -> Result<(), CaptchaError> {
    if duration <= 0.0 {
        return Ok(());
    }
    match cancel {
        Some(cancel) => {
            let deadline = Instant::now() + Duration::from_secs_f64(duration);
            loop {
                if cancel.is_cancelled() {
                    return Err(CaptchaError::cancelled());
                }
                let now = Instant::now();
                if now >= deadline {
                    return Ok(());
                }
                let slice = deadline
                    .saturating_duration_since(now)
                    .min(Duration::from_millis(25));
                tokio::time::sleep(slice).await;
            }
        }
        None => {
            tokio::time::sleep(Duration::from_secs_f64(duration)).await;
            Ok(())
        }
    }
}

async fn await_cancellable<F: Future>(
    future: F,
    cancel: Option<&CancelFlag>,
) -> Result<F::Output, CaptchaError> {
    let Some(cancel) = cancel else {
        return Ok(future.await);
    };
    tokio::pin!(future);
    loop {
        if cancel.is_cancelled() {
            return Err(CaptchaError::cancelled());
        }
        tokio::select! {
            result = &mut future => return Ok(result),
            _ = tokio::time::sleep(Duration::from_millis(25)) => {}
        }
    }
}

/// Create a reCAPTCHA task and return the solved token.
pub async fn solve_recaptcha(
    client_key: &str,
    website_url: &str,
    website_key: &str,
    options: SolveRecaptchaOptions,
) -> Result<CaptchaSolution, CaptchaError> {
    let key = client_key.trim();
    if key.is_empty() {
        return Err(CaptchaError::new(
            "未配置 YesCaptcha ClientKey",
            "ERROR_NO_CLIENT_KEY",
        ));
    }
    if website_url.trim().is_empty() {
        return Err(CaptchaError::new(
            "缺少验证码网页地址",
            "ERROR_NO_WEBSITE_URL",
        ));
    }
    if website_key.trim().is_empty() {
        return Err(CaptchaError::new(
            "登录页未找到 reCAPTCHA sitekey",
            "ERROR_NO_WEBSITE_KEY",
        ));
    }

    let task_type = if SUPPORTED_TASK_TYPES.contains(&options.task_type.as_str()) {
        options.task_type.clone()
    } else {
        DEFAULT_TASK_TYPE.to_owned()
    };

    let mut task = Map::new();
    task.insert("type".to_owned(), Value::String(task_type.clone()));
    task.insert(
        "websiteURL".to_owned(),
        Value::String(website_url.trim().to_owned()),
    );
    task.insert(
        "websiteKey".to_owned(),
        Value::String(website_key.trim().to_owned()),
    );
    if let Some(action) = options.page_action.as_deref() {
        let trimmed = action.trim();
        if !trimmed.is_empty() {
            task.insert("pageAction".to_owned(), Value::String(trimmed.to_owned()));
        }
    }
    let proxy = proxy_fields(options.proxy.as_deref());
    if matches!(
        task_type.as_str(),
        "NoCaptchaTask" | "RecaptchaV2EnterpriseTask"
    ) {
        if proxy.is_empty() {
            return Err(CaptchaError::new(
                "该 YesCaptcha 任务类型需要自有代理，请先在网络设置中配置 proxy_url",
                "ERROR_PROXY_REQUIRED",
            ));
        }
        for (key, value) in proxy {
            task.insert(key, value);
        }
    }

    let base = normalize_api_base(Some(&options.api_base));
    let started = Instant::now();
    if options
        .cancel
        .as_ref()
        .is_some_and(CancelFlag::is_cancelled)
    {
        return Err(CaptchaError::cancelled());
    }

    let create_payload = json!({
        "clientKey": key,
        "task": Value::Object(task),
    });
    let create_future = post_json(
        format!("{base}/createTask"),
        create_payload,
        30.0,
        key,
        options.poster.as_ref(),
    );
    let create_data = await_cancellable(create_future, options.cancel.as_ref()).await??;
    check_api_error(&create_data, key)?;
    let task_id = match create_data.get("taskId") {
        Some(value) if python_truthy(value) => python_str_value(value).trim().to_owned(),
        _ => String::new(),
    };
    if task_id.is_empty() {
        return Err(CaptchaError::new(
            "YesCaptcha 未返回 taskId",
            "ERROR_NO_TASK_ID",
        ));
    }
    emit(
        options.on_log.as_ref(),
        "INFO",
        &format!("YesCaptcha 任务已创建: {task_id}"),
    );

    let total_timeout = options.timeout.max(0.05);
    let deadline = Instant::now() + Duration::from_secs_f64(total_timeout);
    let delay = options.poll_interval.clamp(0.05, MAX_POLL_SECONDS);
    let mut polls = 0usize;
    while Instant::now() < deadline {
        if options
            .cancel
            .as_ref()
            .is_some_and(CancelFlag::is_cancelled)
        {
            return Err(CaptchaError::cancelled());
        }
        let remaining = deadline
            .saturating_duration_since(Instant::now())
            .as_secs_f64();
        let wait_for = delay.min(remaining);
        sleep_cancellable(wait_for, options.cancel.as_ref()).await?;
        if options
            .cancel
            .as_ref()
            .is_some_and(CancelFlag::is_cancelled)
        {
            return Err(CaptchaError::cancelled());
        }
        polls += 1;
        let result_future = post_json(
            format!("{base}/getTaskResult"),
            json!({"clientKey": key, "taskId": task_id}),
            30.0,
            key,
            options.poster.as_ref(),
        );
        let result = await_cancellable(result_future, options.cancel.as_ref()).await??;
        check_api_error(&result, key)?;
        let status = match result.get("status") {
            Some(value) if python_truthy(value) => python_str_value(value).to_lowercase(),
            _ => String::new(),
        };
        if status == "ready" {
            let Some(solution) = result.get("solution").and_then(Value::as_object) else {
                return Err(CaptchaError::new(
                    "YesCaptcha 返回结果缺少 solution",
                    "ERROR_NO_SOLUTION",
                ));
            };
            let token = ["gRecaptchaResponse", "token"]
                .iter()
                .find_map(|field| {
                    solution
                        .get(*field)
                        .filter(|value| python_truthy(value))
                        .map(python_str_value)
                })
                .unwrap_or_default()
                .trim()
                .to_owned();
            if token.is_empty() {
                return Err(CaptchaError::new(
                    "YesCaptcha 返回结果缺少 token",
                    "ERROR_EMPTY_TOKEN",
                ));
            }
            let elapsed = started.elapsed().as_secs_f64();
            emit(
                options.on_log.as_ref(),
                "INFO",
                &format!("YesCaptcha 解题完成，耗时 {elapsed:.1}s"),
            );
            return Ok(CaptchaSolution {
                token,
                task_id,
                task_type,
            });
        }
        if !status.is_empty() && status != "processing" {
            return Err(CaptchaError::new(
                format!("YesCaptcha 任务状态异常: {status}"),
                "ERROR_BAD_STATUS",
            ));
        }
        let elapsed = started.elapsed().as_secs_f64();
        emit(
            options.on_log.as_ref(),
            "INFO",
            &format!("YesCaptcha 识别中...（第 {polls} 次查询，已等待 {elapsed:.0}s）"),
        );
    }

    let elapsed = started.elapsed().as_secs_f64();
    Err(CaptchaError::new(
        format!(
            "YesCaptcha 解题超时（已等待 {elapsed:.0}s）。PornHub 企业版验证码可能较慢，可在设置中把「解题超时」提高到 300 秒后重试。"
        ),
        "ERROR_TASK_TIMEOUT",
    ))
}

/// Backward-compatible reCAPTCHA v2 wrapper around [`solve_recaptcha`].
pub async fn solve_recaptcha_v2(
    client_key: &str,
    website_url: &str,
    website_key: &str,
    options: SolveRecaptchaOptions,
) -> Result<CaptchaSolution, CaptchaError> {
    solve_recaptcha(client_key, website_url, website_key, options).await
}

/// Return the account balance in points; also validates the clientKey.
pub async fn get_yescaptcha_balance_with(
    client_key: &str,
    api_base: &str,
    timeout: f64,
    poster: Option<&CaptchaPoster>,
) -> Result<i64, CaptchaError> {
    let key = client_key.trim();
    if key.is_empty() {
        return Err(CaptchaError::new(
            "未配置 YesCaptcha ClientKey",
            "ERROR_NO_CLIENT_KEY",
        ));
    }
    let base = normalize_api_base(Some(api_base));
    let data = post_json(
        format!("{base}/getBalance"),
        json!({"clientKey": key}),
        timeout,
        key,
        poster,
    )
    .await?;
    check_api_error(&data, key)?;
    let Some(balance) = data.get("balance") else {
        return Err(CaptchaError::new("YesCaptcha 余额响应格式异常", ""));
    };
    let parsed = match balance {
        Value::Bool(flag) => Some(i64::from(*flag)),
        Value::Number(number) => number
            .as_i64()
            .or_else(|| number.as_f64().filter(|v| v.is_finite()).map(|v| v as i64)),
        Value::String(text) => text.trim().parse::<i64>().ok(),
        _ => None,
    };
    parsed.ok_or_else(|| CaptchaError::new("YesCaptcha 余额响应格式异常", ""))
}

/// Return the account balance in points using the default YesCaptcha endpoint.
pub async fn get_yescaptcha_balance(client_key: &str) -> Result<i64, CaptchaError> {
    get_yescaptcha_balance_with(client_key, DEFAULT_API_BASE, 20.0, None).await
}
