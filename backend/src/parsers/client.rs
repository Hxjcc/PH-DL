//! Task-scoped anti-bot HTTP client built on `wreq` + `wreq-util`.
//!
//! Uses Chrome TLS/HTTP2 impersonation, optional HTTP/SOCKS5 proxy, bounded
//! concurrency, retries with exponential backoff, and manual redirect handling
//! so site cookies are only ever injected on `is_cookie_origin` URLs.

use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use chrono::{DateTime, NaiveDateTime, Utc};
use futures_util::StreamExt;
use rand::Rng;
use thiserror::Error;
use url::Url;
use wreq::redirect::Policy;
use wreq_util::{Emulation, Platform, Profile};

use super::challenge::{
    self, MAX_CHALLENGE_SOLVES, SetCookieEntry, parse_set_cookie_header_entries,
};
use super::urls::{is_cookie_origin, is_media_url};
use super::util::urljoin;

pub use wreq::StatusCode;
pub use wreq::header::{HeaderMap, HeaderValue};

const DEFAULT_TIMEOUT: Duration = Duration::from_secs(30);
const DEFAULT_MAX_RETRIES: usize = 3;
const DEFAULT_MAX_CONCURRENCY: usize = 5;
const DEFAULT_MAX_REDIRECTS: usize = 10;
const DEFAULT_RETRY_DELAY_BASE: Duration = Duration::from_millis(500);
const DEFAULT_RETRY_DELAY_MAX: Duration = Duration::from_secs(5);
const CHROME_PROFILES: [Profile; 6] = [
    Profile::Chrome136,
    Profile::Chrome131,
    Profile::Chrome124,
    Profile::Chrome123,
    Profile::Chrome120,
    Profile::Chrome119,
];

fn choose_chrome_profile() -> Profile {
    let idx = rand::thread_rng().gen_range(0..CHROME_PROFILES.len());
    CHROME_PROFILES[idx]
}

fn site_forces_http1(site: Option<&str>) -> bool {
    !matches!(
        site.map(|s| s.trim().to_ascii_lowercase()).as_deref(),
        Some("xhamster" | "xh")
    )
}

fn is_http2_protocol_error(err: &SiteHttpError) -> bool {
    let msg = err.to_string().to_ascii_lowercase();
    msg.contains("http/2")
        || msg.contains("http2")
        || msg.contains("h2")
        || msg.contains("goaway")
        || msg.contains("stream error")
}

fn build_chrome_emulation(profile: Profile, force_http1: bool) -> wreq::Emulation {
    let mut emulation = wreq::IntoEmulation::into_emulation(
        Emulation::builder()
            .profile(profile)
            .platform(Platform::Windows)
            .http2(!force_http1)
            .build(),
    );
    if force_http1 {
        emulation.headers.remove("priority");
        if let Some(tls) = emulation.tls_options.as_mut() {
            tls.alps_protocols = None;
        }
    }
    emulation
        .headers
        .entry("upgrade-insecure-requests")
        .or_insert_with(|| HeaderValue::from_static("1"));
    emulation
        .headers
        .entry("sec-fetch-user")
        .or_insert_with(|| HeaderValue::from_static("?1"));
    emulation
}

fn build_wreq_client(
    profile: Profile,
    force_http1: bool,
    timeout: Duration,
    pool_size: usize,
    proxy_url: Option<&str>,
) -> Result<wreq::Client, SiteHttpError> {
    let emulation = build_chrome_emulation(profile, force_http1);
    let mut builder = wreq::Client::builder()
        .emulation(emulation)
        .redirect(Policy::none())
        .timeout(timeout)
        .connect_timeout(timeout)
        .pool_max_size(pool_size)
        .pool_max_idle_per_host(pool_size);
    if force_http1 {
        builder = builder.http1_only();
    }
    builder = match proxy_url.map(str::trim).filter(|value| !value.is_empty()) {
        Some(proxy_url) => {
            let parsed = Url::parse(proxy_url)
                .map_err(|err| SiteHttpError::InvalidProxy(err.to_string()))?;
            match parsed.scheme() {
                "http" | "https" | "socks4" | "socks4a" | "socks5" | "socks5h" => {}
                scheme => {
                    return Err(SiteHttpError::InvalidProxy(format!(
                        "unsupported proxy scheme: {scheme}"
                    )));
                }
            }
            let proxy = wreq::Proxy::all(proxy_url)
                .map_err(|err| SiteHttpError::InvalidProxy(err.without_uri().to_string()))?;
            builder.proxy(proxy)
        }
        None => builder.no_proxy(),
    };
    builder
        .build()
        .map_err(|err| SiteHttpError::BuildClient(err.without_uri().to_string()))
}

pub type CookieOriginMatcher = Arc<dyn Fn(&str) -> bool + Send + Sync>;

#[derive(Debug, Error)]
pub enum SiteHttpError {
    #[error("invalid proxy URL: {0}")]
    InvalidProxy(String),
    #[error("invalid URL: {0}")]
    InvalidUrl(String),
    #[error("failed to build HTTP client: {0}")]
    BuildClient(String),
    #[error("invalid cookie header: {0}")]
    InvalidCookie(String),
    #[error("request timed out after {0:?}")]
    Timeout(Duration),
    #[error("request failed: {0}")]
    Request(String),
    #[error("failed to read response body: {0}")]
    Body(String),
    #[error("页面响应体积超出限制")]
    PageTooLarge,
    #[error("invalid redirect location: {0}")]
    InvalidRedirect(String),
    #[error("exceeded maximum of {0} redirects")]
    TooManyRedirects(usize),
    #[error("HTTP client concurrency semaphore closed")]
    SemaphoreClosed,
}

impl SiteHttpError {
    fn is_retryable(&self) -> bool {
        matches!(self, Self::Timeout(_) | Self::Request(_) | Self::Body(_))
    }
}

#[derive(Clone)]
pub struct SiteHttpClientConfig {
    pub site: String,
    pub cookie: String,
    pub proxy_url: Option<String>,
    pub timeout: Duration,
    pub max_retries: usize,
    pub max_concurrency: usize,
    pub max_redirects: usize,
    pub retry_delay_base: Duration,
    pub retry_delay_max: Duration,
    pub allow_cookie_url: Option<CookieOriginMatcher>,
}

impl Default for SiteHttpClientConfig {
    fn default() -> Self {
        Self {
            site: "pornhub".to_owned(),
            cookie: String::new(),
            proxy_url: None,
            timeout: DEFAULT_TIMEOUT,
            max_retries: DEFAULT_MAX_RETRIES,
            max_concurrency: DEFAULT_MAX_CONCURRENCY,
            max_redirects: DEFAULT_MAX_REDIRECTS,
            retry_delay_base: DEFAULT_RETRY_DELAY_BASE,
            retry_delay_max: DEFAULT_RETRY_DELAY_MAX,
            allow_cookie_url: None,
        }
    }
}

impl SiteHttpClientConfig {
    pub fn new(site: impl Into<String>) -> Self {
        Self {
            site: site.into(),
            ..Self::default()
        }
    }

    pub fn cookie(mut self, cookie: impl Into<String>) -> Self {
        self.cookie = cookie.into();
        self
    }

    pub fn proxy_url(mut self, proxy_url: impl Into<String>) -> Self {
        self.proxy_url = Some(proxy_url.into());
        self
    }

    pub fn timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }

    pub fn max_retries(mut self, max_retries: usize) -> Self {
        self.max_retries = max_retries;
        self
    }

    pub fn max_concurrency(mut self, max_concurrency: usize) -> Self {
        self.max_concurrency = max_concurrency.max(1);
        self
    }

    pub fn max_redirects(mut self, max_redirects: usize) -> Self {
        self.max_redirects = max_redirects;
        self
    }

    pub fn retry_delay_base(mut self, delay: Duration) -> Self {
        self.retry_delay_base = delay;
        self
    }

    pub fn retry_delay_max(mut self, delay: Duration) -> Self {
        self.retry_delay_max = delay;
        self
    }

    /// Override the cookie-origin predicate (mirrors Python's `allow_cookie_url`).
    /// Production callers should leave this unset so `is_cookie_origin` is used.
    pub fn allow_cookie_url<F>(mut self, matcher: F) -> Self
    where
        F: Fn(&str) -> bool + Send + Sync + 'static,
    {
        self.allow_cookie_url = Some(Arc::new(matcher));
        self
    }
}

#[derive(Debug, Clone)]
pub struct HttpResponse<T> {
    pub status: StatusCode,
    pub headers: HeaderMap,
    pub final_url: String,
    pub body: T,
}

#[derive(Clone)]
pub struct SiteHttpClient {
    client: wreq::Client,
    site: String,
    cookie: Option<HeaderValue>,
    allow_cookie_url: CookieOriginMatcher,
    timeout: Duration,
    max_retries: usize,
    max_redirects: usize,
    retry_delay_base: Duration,
    retry_delay_max: Duration,
    semaphore: Arc<tokio::sync::Semaphore>,
}

impl std::fmt::Debug for SiteHttpClient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SiteHttpClient")
            .field("site", &self.site)
            .field("has_cookie", &self.cookie.is_some())
            .field("timeout", &self.timeout)
            .field("max_retries", &self.max_retries)
            .field("max_redirects", &self.max_redirects)
            .finish_non_exhaustive()
    }
}

struct RawResponse {
    status: StatusCode,
    headers: HeaderMap,
    final_url: String,
    body: Vec<u8>,
}

impl SiteHttpClient {
    pub fn new(config: SiteHttpClientConfig) -> Result<Self, SiteHttpError> {
        let timeout = config.timeout;
        let max_retries = config.max_retries;
        let max_concurrency = config.max_concurrency.max(1);
        let max_redirects = config.max_redirects;
        let retry_delay_base = config.retry_delay_base;
        let retry_delay_max = config.retry_delay_max;

        let force_http1 = site_forces_http1(Some(&config.site));
        let client = build_wreq_client(
            choose_chrome_profile(),
            force_http1,
            timeout,
            max_concurrency.saturating_add(2),
            config.proxy_url.as_deref(),
        )?;

        let trimmed_cookie = config.cookie.trim();
        let cookie = if trimmed_cookie.is_empty() {
            None
        } else {
            Some(
                trimmed_cookie
                    .parse::<HeaderValue>()
                    .map_err(|err| SiteHttpError::InvalidCookie(err.to_string()))?,
            )
        };

        let site = config.site;
        let allow_cookie_url: CookieOriginMatcher = match config.allow_cookie_url {
            Some(matcher) => matcher,
            None => {
                let site = site.clone();
                Arc::new(move |url: &str| is_cookie_origin(url, &site))
            }
        };

        Ok(Self {
            client,
            site,
            cookie,
            allow_cookie_url,
            timeout,
            max_retries,
            max_redirects,
            retry_delay_base,
            retry_delay_max,
            semaphore: Arc::new(tokio::sync::Semaphore::new(max_concurrency)),
        })
    }

    pub fn site(&self) -> &str {
        &self.site
    }

    /// Fetch a URL and return the response body decoded as UTF-8 (lossy).
    pub async fn get_text(&self, url: &str) -> Result<HttpResponse<String>, SiteHttpError> {
        let raw = self.fetch_with_retries(url).await?;
        let body = decode_page(raw.body)?;
        Ok(HttpResponse {
            status: raw.status,
            headers: raw.headers,
            final_url: raw.final_url,
            body,
        })
    }

    /// Fetch a URL and return the raw response bytes.
    pub async fn get_bytes(&self, url: &str) -> Result<HttpResponse<Vec<u8>>, SiteHttpError> {
        let raw = self.fetch_with_retries(url).await?;
        Ok(HttpResponse {
            status: raw.status,
            headers: raw.headers,
            final_url: raw.final_url,
            body: raw.body,
        })
    }

    async fn fetch_with_retries(&self, url: &str) -> Result<RawResponse, SiteHttpError> {
        let parsed = Url::parse(url).map_err(|err| SiteHttpError::InvalidUrl(err.to_string()))?;
        match parsed.scheme() {
            "http" | "https" => {}
            scheme => {
                return Err(SiteHttpError::InvalidUrl(format!(
                    "unsupported scheme: {scheme}"
                )));
            }
        }

        let _permit = self
            .semaphore
            .acquire()
            .await
            .map_err(|_| SiteHttpError::SemaphoreClosed)?;

        let mut last_error: Option<SiteHttpError> = None;
        for attempt in 0..=self.max_retries {
            match self.fetch_following_redirects(parsed.clone()).await {
                Ok(response) => {
                    if attempt < self.max_retries && is_retryable_status(response.status) {
                        self.sleep_before_retry(attempt).await;
                        continue;
                    }
                    return Ok(response);
                }
                Err(err) if attempt < self.max_retries && err.is_retryable() => {
                    last_error = Some(err);
                    self.sleep_before_retry(attempt).await;
                }
                Err(err) => return Err(err),
            }
        }

        Err(last_error.unwrap_or_else(|| {
            SiteHttpError::Request("request failed without an error".to_owned())
        }))
    }

    async fn fetch_following_redirects(&self, initial: Url) -> Result<RawResponse, SiteHttpError> {
        let mut current = initial;
        let mut redirects = 0usize;
        loop {
            let mut request = self.client.get(current.as_str());
            if let Some(cookie) = &self.cookie
                && (self.allow_cookie_url)(current.as_str())
            {
                request = request.header(wreq::header::COOKIE, cookie.clone());
            }

            let response = match tokio::time::timeout(self.timeout, request.send()).await {
                Err(_) => return Err(SiteHttpError::Timeout(self.timeout)),
                Ok(Err(err)) => return Err(map_request_error(err, self.timeout)),
                Ok(Ok(response)) => response,
            };

            let status = response.status();
            let headers = response.headers().clone();
            if is_redirect_status(status)
                && let Some(location) = headers
                    .get(wreq::header::LOCATION)
                    .and_then(|value| value.to_str().ok())
            {
                if redirects >= self.max_redirects {
                    return Err(SiteHttpError::TooManyRedirects(self.max_redirects));
                }
                let next = current
                    .join(location)
                    .map_err(|err| SiteHttpError::InvalidRedirect(err.to_string()))?;
                match next.scheme() {
                    "http" | "https" => {}
                    scheme => {
                        return Err(SiteHttpError::InvalidRedirect(format!(
                            "unsupported redirect scheme: {scheme}"
                        )));
                    }
                }
                current = next;
                redirects += 1;
                drop(response);
                continue;
            }

            let body = self.read_body(response).await?;
            return Ok(RawResponse {
                status,
                headers,
                final_url: current.to_string(),
                body,
            });
        }
    }

    async fn read_body(&self, response: wreq::Response) -> Result<Vec<u8>, SiteHttpError> {
        read_page_bytes(response, self.timeout).await
    }

    async fn sleep_before_retry(&self, attempt: usize) {
        let shift = u32::try_from(attempt).unwrap_or(u32::MAX).min(31);
        let factor = 1u32.checked_shl(shift).unwrap_or(u32::MAX);
        let delay = self
            .retry_delay_base
            .saturating_mul(factor)
            .min(self.retry_delay_max);
        if !delay.is_zero() {
            tokio::time::sleep(delay).await;
        }
    }
}

fn decode_page(bytes: Vec<u8>) -> Result<String, SiteHttpError> {
    match String::from_utf8(bytes) {
        Ok(text) => Ok(text),
        Err(err) => {
            let mut text = String::new();
            for chunk in err.as_bytes().utf8_chunks() {
                let extra = if chunk.invalid().is_empty() { 0 } else { 3 };
                if chunk.valid().len() + extra > MAX_PAGE_BYTES - text.len() {
                    return Err(SiteHttpError::PageTooLarge);
                }
                text.push_str(chunk.valid());
                if extra != 0 {
                    text.push(char::REPLACEMENT_CHARACTER);
                }
            }
            Ok(text)
        }
    }
}

async fn read_page_bytes(
    response: wreq::Response,
    timeout: Duration,
) -> Result<Vec<u8>, SiteHttpError> {
    let read = async {
        let mut body = Vec::new();
        let mut stream = response.bytes_stream();
        while let Some(chunk) = stream.next().await {
            let chunk = chunk.map_err(|err| map_body_error(err, timeout))?;
            if chunk.len() > MAX_PAGE_BYTES - body.len() {
                return Err(SiteHttpError::PageTooLarge);
            }
            let required = body.len() + chunk.len();
            if required > body.capacity() {
                let target = required.next_power_of_two().min(MAX_PAGE_BYTES);
                body.reserve_exact(target - body.len());
            }
            body.extend_from_slice(&chunk);
        }
        Ok(body)
    };
    tokio::time::timeout(timeout, read)
        .await
        .map_err(|_| SiteHttpError::Timeout(timeout))?
}

fn map_request_error(err: wreq::Error, timeout: Duration) -> SiteHttpError {
    if err.is_timeout() {
        SiteHttpError::Timeout(timeout)
    } else {
        SiteHttpError::Request(err.without_uri().to_string())
    }
}

fn map_body_error(err: wreq::Error, timeout: Duration) -> SiteHttpError {
    if err.is_timeout() {
        SiteHttpError::Timeout(timeout)
    } else {
        SiteHttpError::Body(err.without_uri().to_string())
    }
}

fn is_retryable_status(status: StatusCode) -> bool {
    matches!(status.as_u16(), 408 | 425 | 429 | 500 | 502 | 503 | 504)
}

fn is_redirect_status(status: StatusCode) -> bool {
    matches!(status.as_u16(), 301 | 302 | 303 | 307 | 308)
}

// ---------------------------------------------------------------------------
// TaskHttpContext: semantic port of backend/app/parsers/http_session.py
// ---------------------------------------------------------------------------

const MAX_PAGE_BYTES: usize = 8 * 1024 * 1024;
const MAX_SESSION_COOKIES: usize = 128;
const TASK_DEFAULT_TIMEOUT: Duration = Duration::from_secs(20);
const TASK_DEFAULT_MAX_RETRIES: usize = 3;
const TASK_DEFAULT_CONCURRENCY: usize = 5;
const TASK_DEFAULT_RETRY_DELAY_BASE: f64 = 2.0;
const TASK_DEFAULT_RETRY_DELAY_MAX: f64 = 10.0;

pub type TaskLogCallback = Arc<dyn Fn(&str, &str) + Send + Sync>;
pub type TaskAllowCallback = Arc<dyn Fn(&str) -> bool + Send + Sync>;

/// Cancellation flag shared across a task.
#[derive(Clone, Debug, Default)]
pub struct CancelFlag {
    flag: Arc<AtomicBool>,
    notify: Arc<tokio::sync::Notify>,
    external: bool,
}

impl CancelFlag {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn from_atomic(flag: Arc<AtomicBool>) -> Self {
        Self {
            flag,
            external: true,
            ..Self::default()
        }
    }

    pub fn cancel(&self) {
        self.flag.store(true, Ordering::SeqCst);
        self.notify.notify_waiters();
    }

    pub fn is_cancelled(&self) -> bool {
        self.flag.load(Ordering::SeqCst)
    }

    pub async fn cancelled(&self) {
        loop {
            let notified = self.notify.notified();
            if self.is_cancelled() {
                return;
            }
            if !self.external {
                notified.await;
                return;
            }
            // Legacy callers can set the shared atomic without calling cancel().
            tokio::select! {
                _ = notified => return,
                _ = tokio::time::sleep(Duration::from_millis(50)) => {}
            }
        }
    }
}

/// Single-hop HTTP request passed to a custom transport (used by unit tests).
#[derive(Debug, Clone)]
pub struct RawHttpRequest {
    pub method: String,
    pub url: String,
    pub cookies: BTreeMap<String, String>,
    pub headers: Vec<(String, String)>,
    pub body: Option<Vec<u8>>,
    pub timeout: Duration,
}

/// Single-hop HTTP response returned by a transport.
#[derive(Debug, Clone, Default)]
pub struct RawHttpResponse {
    pub status_code: u16,
    pub text: String,
    pub final_url: String,
    pub location: Option<String>,
    pub set_cookies: Vec<String>,
}

pub type TaskTransportFuture =
    Pin<Box<dyn Future<Output = Result<RawHttpResponse, SiteHttpError>> + Send>>;
pub type TaskTransportFn = Arc<dyn Fn(RawHttpRequest) -> TaskTransportFuture + Send + Sync>;

#[derive(Debug, Clone, Error, PartialEq, Eq)]
pub enum TaskHttpError {
    #[error("操作已取消")]
    Cancelled,
    #[error("{0}")]
    Message(String),
}

impl TaskHttpError {
    pub fn message(&self) -> String {
        match self {
            Self::Cancelled => "操作已取消".to_owned(),
            Self::Message(message) => message.clone(),
        }
    }

    pub fn is_cancelled(&self) -> bool {
        matches!(self, Self::Cancelled)
    }
}

/// Result of a request after automatic PoW challenge solving and retries.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PowFetchResult {
    pub text: String,
    pub final_url: String,
    pub status_code: u16,
    pub challenge_solves: usize,
    pub retried: bool,
}

/// Per-request options for [`TaskHttpContext::fetch_with_pow`].
#[derive(Debug, Clone)]
pub struct FetchOptions {
    pub method: String,
    pub body: Option<Vec<u8>>,
    pub headers: BTreeMap<String, String>,
    pub referer: Option<String>,
    pub follow_redirects: Option<bool>,
    pub timeout: Option<Duration>,
    pub max_retries: Option<usize>,
    pub retry_delay_base: Option<f64>,
    pub retry_delay_max: Option<f64>,
    pub log_label: String,
}

impl Default for FetchOptions {
    fn default() -> Self {
        Self {
            method: "GET".to_owned(),
            body: None,
            headers: BTreeMap::new(),
            referer: None,
            follow_redirects: None,
            timeout: None,
            max_retries: None,
            retry_delay_base: None,
            retry_delay_max: None,
            log_label: "请求".to_owned(),
        }
    }
}

impl FetchOptions {
    pub fn get() -> Self {
        Self::default()
    }

    pub fn post() -> Self {
        Self {
            method: "POST".to_owned(),
            ..Self::default()
        }
    }

    pub fn header(mut self, name: impl Into<String>, value: impl Into<String>) -> Self {
        self.headers.insert(name.into(), value.into());
        self
    }

    pub fn headers(mut self, headers: BTreeMap<String, String>) -> Self {
        self.headers.extend(headers);
        self
    }

    pub fn referer(mut self, referer: impl Into<String>) -> Self {
        self.referer = Some(referer.into());
        self
    }

    pub fn follow_redirects(mut self, follow: bool) -> Self {
        self.follow_redirects = Some(follow);
        self
    }

    pub fn timeout(mut self, timeout: Duration) -> Self {
        self.timeout = Some(timeout);
        self
    }

    pub fn timeout_secs(mut self, secs: f64) -> Self {
        self.timeout = Some(Duration::from_secs_f64(secs.max(0.0)));
        self
    }

    pub fn max_retries(mut self, max_retries: usize) -> Self {
        self.max_retries = Some(max_retries);
        self
    }

    pub fn retry_delay_base(mut self, seconds: f64) -> Self {
        self.retry_delay_base = Some(seconds);
        self
    }

    pub fn retry_delay_max(mut self, seconds: f64) -> Self {
        self.retry_delay_max = Some(seconds);
        self
    }

    pub fn log_label(mut self, label: impl Into<String>) -> Self {
        self.log_label = label.into();
        self
    }
}

#[derive(Clone)]
pub struct TaskHttpClientConfig {
    pub cookie_str: String,
    pub proxy_url: Option<String>,
    pub concurrency: usize,
    pub timeout: Duration,
    pub max_retries: usize,
    pub retry_delay_base: f64,
    pub retry_delay_max: f64,
    pub min_request_interval: Option<f64>,
    pub site: Option<String>,
    pub allow_url: Option<TaskAllowCallback>,
    pub allow_cookie_url: Option<CookieOriginMatcher>,
    pub cancel: Option<CancelFlag>,
    pub on_log: Option<TaskLogCallback>,
    pub transport: Option<TaskTransportFn>,
}

impl Default for TaskHttpClientConfig {
    fn default() -> Self {
        Self {
            cookie_str: String::new(),
            proxy_url: None,
            concurrency: TASK_DEFAULT_CONCURRENCY,
            timeout: TASK_DEFAULT_TIMEOUT,
            max_retries: TASK_DEFAULT_MAX_RETRIES,
            retry_delay_base: TASK_DEFAULT_RETRY_DELAY_BASE,
            retry_delay_max: TASK_DEFAULT_RETRY_DELAY_MAX,
            min_request_interval: None,
            site: None,
            allow_url: None,
            allow_cookie_url: None,
            cancel: None,
            on_log: None,
            transport: None,
        }
    }
}

impl TaskHttpClientConfig {
    pub fn cookie_str(mut self, cookie_str: impl Into<String>) -> Self {
        self.cookie_str = cookie_str.into();
        self
    }

    pub fn proxy_url(mut self, proxy_url: impl Into<String>) -> Self {
        self.proxy_url = Some(proxy_url.into());
        self
    }

    pub fn concurrency(mut self, concurrency: usize) -> Self {
        self.concurrency = concurrency.max(1);
        self
    }

    pub fn timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }

    pub fn timeout_secs(mut self, seconds: f64) -> Self {
        self.timeout = Duration::from_secs_f64(seconds.max(0.0));
        self
    }

    pub fn max_retries(mut self, max_retries: usize) -> Self {
        self.max_retries = max_retries;
        self
    }

    pub fn retry_delay_base(mut self, seconds: f64) -> Self {
        self.retry_delay_base = seconds;
        self
    }

    pub fn retry_delay_max(mut self, seconds: f64) -> Self {
        self.retry_delay_max = seconds;
        self
    }

    pub fn min_request_interval(mut self, seconds: f64) -> Self {
        self.min_request_interval = Some(seconds);
        self
    }

    pub fn site(mut self, site: impl Into<String>) -> Self {
        self.site = Some(site.into());
        self
    }

    pub fn allow_url<F>(mut self, matcher: F) -> Self
    where
        F: Fn(&str) -> bool + Send + Sync + 'static,
    {
        self.allow_url = Some(Arc::new(matcher));
        self
    }

    pub fn allow_cookie_url<F>(mut self, matcher: F) -> Self
    where
        F: Fn(&str) -> bool + Send + Sync + 'static,
    {
        self.allow_cookie_url = Some(Arc::new(matcher));
        self
    }

    pub fn cancel(mut self, cancel: CancelFlag) -> Self {
        self.cancel = Some(cancel);
        self
    }

    pub fn on_log<F>(mut self, callback: F) -> Self
    where
        F: Fn(&str, &str) + Send + Sync + 'static,
    {
        self.on_log = Some(Arc::new(callback));
        self
    }

    pub fn transport(mut self, transport: TaskTransportFn) -> Self {
        self.transport = Some(transport);
        self
    }
}

/// Parse a raw cookie header string into a name -> value map.
pub fn parse_cookie_string(cookie_str: Option<&str>) -> BTreeMap<String, String> {
    let Some(raw) = cookie_str else {
        return BTreeMap::new();
    };
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return BTreeMap::new();
    }
    let mut result = BTreeMap::new();
    for pair in trimmed.split(';') {
        let pair = pair.trim();
        let Some((name, value)) = pair.split_once('=') else {
            continue;
        };
        let name = name.trim();
        if name.is_empty() {
            continue;
        }
        let value = value.trim();
        let value = value
            .strip_prefix('"')
            .and_then(|inner| inner.strip_suffix('"'))
            .unwrap_or(value);
        result.insert(name.to_owned(), value.to_owned());
    }
    result
}

fn format_site_error(err: &SiteHttpError) -> String {
    let raw = err.to_string();
    let first = raw.trim().lines().next().unwrap_or("").trim();
    let kind = match err {
        SiteHttpError::Timeout(_) => "TimeoutError",
        SiteHttpError::Request(_) => "ConnectionError",
        SiteHttpError::Body(_) => "ConnectionError",
        _ => "RequestException",
    };
    if first.is_empty() {
        return kind.to_owned();
    }
    let truncated: String = first.chars().take(120).collect();
    format!("{kind}: {truncated}")
}

fn cookie_entry_expired(entry: &SetCookieEntry, now: DateTime<Utc>) -> bool {
    if let Some(max_age) = entry.max_age.as_deref()
        && let Ok(seconds) = max_age.trim().parse::<i64>()
    {
        return seconds <= 0;
    }
    let Some(expires) = entry.expires.as_deref() else {
        return false;
    };
    let trimmed = expires.trim();
    if let Ok(parsed) = DateTime::parse_from_rfc2822(trimmed) {
        return parsed.with_timezone(&Utc) <= now;
    }
    if let Ok(parsed) = DateTime::parse_from_rfc3339(trimmed) {
        return parsed.with_timezone(&Utc) <= now;
    }
    for format in ["%a, %d %b %Y %H:%M:%S GMT", "%a, %d %b %Y %H:%M:%S"] {
        if let Ok(naive) = NaiveDateTime::parse_from_str(trimmed, format) {
            return naive.and_utc() <= now;
        }
    }
    false
}

/// Parse response `Set-Cookie` headers into a short-lived task cookie jar.
/// `None` values indicate an expired/deleted cookie.
pub fn parse_set_cookie_headers(set_cookie_headers: &[String]) -> BTreeMap<String, Option<String>> {
    let mut result = BTreeMap::new();
    let now = Utc::now();
    for header in set_cookie_headers {
        for entry in parse_set_cookie_header_entries(header) {
            let expired = cookie_entry_expired(&entry, now);
            result.insert(entry.name, if expired { None } else { Some(entry.value) });
        }
    }
    result
}

#[derive(Default)]
struct CookieStore {
    session: Vec<(String, String)>,
    pow: Vec<(String, String)>,
    deleted: BTreeSet<String>,
}

impl CookieStore {
    fn remove_from(list: &mut Vec<(String, String)>, name: &str) {
        list.retain(|(key, _)| key != name);
    }

    fn insert_into(list: &mut Vec<(String, String)>, name: &str, value: &str) {
        Self::remove_from(list, name);
        list.push((name.to_owned(), value.to_owned()));
    }

    fn get_from(list: &[(String, String)], name: &str) -> Option<String> {
        list.iter()
            .find(|(key, _)| key == name)
            .map(|(_, value)| value.clone())
    }
}

const ADAPTIVE_PACING_BASE_SECS: f64 = 0.04;
const ADAPTIVE_PACING_MAX_SECS: f64 = 0.60;
const ADAPTIVE_PACING_HEALTHY_STEP: usize = 20;

#[derive(Debug, Default)]
struct PacingState {
    next_dispatch_at: Option<Instant>,
    cooldown_until: Option<Instant>,
    consecutive_403: usize,
    consecutive_conn_errors: usize,
    pow_ready_at: Option<Instant>,
    current_interval: f64,
    healthy_streak: usize,
}

enum TaskTransport {
    Wreq {
        primary: wreq::Client,
        http1_fallback: Option<wreq::Client>,
    },
    Custom(TaskTransportFn),
}

enum RawCallError {
    Cancelled,
    Transient(SiteHttpError),
    Fatal {
        type_name: &'static str,
        detail: String,
    },
}

impl RawCallError {
    fn value(detail: impl Into<String>) -> Self {
        Self::Fatal {
            type_name: "ValueError",
            detail: detail.into(),
        }
    }
}

pub struct TaskHttpContext {
    site: Option<String>,
    base_cookies: BTreeMap<String, String>,
    cookies: Mutex<CookieStore>,
    timeout: Duration,
    max_retries: usize,
    retry_delay_base: f64,
    retry_delay_max: f64,
    min_request_interval: f64,
    adaptive_pacing: bool,
    allow_url: Option<TaskAllowCallback>,
    allow_cookie_url: Option<CookieOriginMatcher>,
    cancel: CancelFlag,
    on_log: Option<TaskLogCallback>,
    transport: TaskTransport,
    challenge_lock: tokio::sync::Mutex<()>,
    pacing: Mutex<PacingState>,
    in_flight_sem: Arc<tokio::sync::Semaphore>,
    challenge_generation: AtomicUsize,
    challenge_solve_count: AtomicUsize,
    challenge_reuse_count: AtomicUsize,
}

impl std::fmt::Debug for TaskHttpContext {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TaskHttpContext")
            .field("site", &self.site)
            .field("has_cookie", &!self.base_cookies.is_empty())
            .field("timeout", &self.timeout)
            .field("max_retries", &self.max_retries)
            .finish_non_exhaustive()
    }
}

impl TaskHttpContext {
    pub fn new(config: TaskHttpClientConfig) -> Result<Self, SiteHttpError> {
        let concurrency = config.concurrency.max(1);
        let timeout = config.timeout;
        let max_retries = config.max_retries;
        let retry_delay_base = config.retry_delay_base;
        let retry_delay_max = config.retry_delay_max;
        let (min_request_interval, adaptive_pacing) = match config.min_request_interval {
            Some(value) => (value.max(0.0), false),
            None => {
                if retry_delay_base > 0.0 && concurrency > 1 {
                    (ADAPTIVE_PACING_BASE_SECS, true)
                } else {
                    (0.0, false)
                }
            }
        };
        let site = config
            .site
            .map(|value| value.trim().to_lowercase())
            .filter(|value| !value.is_empty());
        let proxy_url = config
            .proxy_url
            .map(|value| value.trim().to_owned())
            .filter(|value| !value.is_empty());

        let transport = if let Some(transport) = config.transport {
            TaskTransport::Custom(transport)
        } else {
            let pool_size = concurrency.saturating_add(2).clamp(4, 32);
            let profile = choose_chrome_profile();
            let force_http1 = site_forces_http1(site.as_deref());
            let primary = build_wreq_client(
                profile,
                force_http1,
                timeout,
                pool_size,
                proxy_url.as_deref(),
            )?;
            let http1_fallback = if force_http1 {
                None
            } else {
                build_wreq_client(profile, true, timeout, pool_size, proxy_url.as_deref()).ok()
            };
            TaskTransport::Wreq {
                primary,
                http1_fallback,
            }
        };

        let allow_url = match config.allow_url {
            Some(matcher) => Some(matcher),
            None => site.clone().map(|site| {
                let site = site.clone();
                Arc::new(move |url: &str| is_media_url(url, &site)) as TaskAllowCallback
            }),
        };
        let allow_cookie_url = match config.allow_cookie_url {
            Some(matcher) => Some(matcher),
            None => site.clone().map(|site| {
                let site = site.clone();
                Arc::new(move |url: &str| is_cookie_origin(url, &site)) as CookieOriginMatcher
            }),
        };

        Ok(Self {
            site,
            base_cookies: parse_cookie_string(Some(&config.cookie_str)),
            cookies: Mutex::new(CookieStore::default()),
            timeout,
            max_retries,
            retry_delay_base,
            retry_delay_max,
            min_request_interval,
            adaptive_pacing,
            allow_url,
            allow_cookie_url,
            cancel: config.cancel.unwrap_or_default(),
            on_log: config.on_log,
            transport,
            challenge_lock: tokio::sync::Mutex::new(()),
            pacing: Mutex::new(PacingState {
                current_interval: min_request_interval,
                ..PacingState::default()
            }),
            in_flight_sem: Arc::new(tokio::sync::Semaphore::new(concurrency)),
            challenge_generation: AtomicUsize::new(0),
            challenge_solve_count: AtomicUsize::new(0),
            challenge_reuse_count: AtomicUsize::new(0),
        })
    }

    pub fn with_site(site: &str) -> Result<Self, SiteHttpError> {
        Self::new(TaskHttpClientConfig::default().site(site))
    }

    pub fn site(&self) -> Option<&str> {
        self.site.as_deref()
    }

    pub fn retry_delay_base(&self) -> f64 {
        self.retry_delay_base
    }

    pub fn retry_delay_max(&self) -> f64 {
        self.retry_delay_max
    }

    pub fn cancel_flag(&self) -> CancelFlag {
        self.cancel.clone()
    }

    pub fn is_cancelled(&self) -> bool {
        self.cancel.is_cancelled()
    }

    pub fn emit(&self, level: &str, message: &str) {
        if let Some(callback) = &self.on_log {
            callback(level, message);
        }
    }

    pub fn challenge_solve_count(&self) -> usize {
        self.challenge_solve_count.load(Ordering::SeqCst)
    }

    pub fn challenge_reuse_count(&self) -> usize {
        self.challenge_reuse_count.load(Ordering::SeqCst)
    }

    pub fn challenge_generation(&self) -> usize {
        self.challenge_generation.load(Ordering::SeqCst)
    }

    pub fn base_cookies(&self) -> BTreeMap<String, String> {
        self.base_cookies.clone()
    }

    pub fn has_base_cookies(&self) -> bool {
        !self.base_cookies.is_empty()
    }

    pub fn session_cookies_snapshot(&self) -> BTreeMap<String, String> {
        let store = self.cookies.lock().unwrap_or_else(|e| e.into_inner());
        store.session.iter().cloned().collect()
    }

    pub fn pow_cookies_snapshot(&self) -> BTreeMap<String, String> {
        let store = self.cookies.lock().unwrap_or_else(|e| e.into_inner());
        store.pow.iter().cloned().collect()
    }

    pub fn deleted_cookies_snapshot(&self) -> BTreeSet<String> {
        let store = self.cookies.lock().unwrap_or_else(|e| e.into_inner());
        store.deleted.clone()
    }

    pub fn get_session_cookie(&self, name: &str) -> Option<String> {
        let store = self.cookies.lock().unwrap_or_else(|e| e.into_inner());
        CookieStore::get_from(&store.session, name)
    }

    pub fn get_pow_cookie(&self, name: &str) -> Option<String> {
        let store = self.cookies.lock().unwrap_or_else(|e| e.into_inner());
        CookieStore::get_from(&store.pow, name)
    }

    pub fn has_pow_cookie(&self, name: &str) -> bool {
        self.get_pow_cookie(name).is_some()
    }

    pub fn set_session_cookie(&self, name: &str, value: &str) {
        let mut store = self.cookies.lock().unwrap_or_else(|e| e.into_inner());
        store.deleted.remove(name);
        CookieStore::insert_into(&mut store.session, name, value);
        while store.session.len() > MAX_SESSION_COOKIES {
            store.session.remove(0);
        }
    }

    pub fn remove_session_cookie(&self, name: &str) {
        let mut store = self.cookies.lock().unwrap_or_else(|e| e.into_inner());
        CookieStore::remove_from(&mut store.session, name);
    }

    pub fn set_pow_cookie(&self, name: &str, value: &str) {
        let mut store = self.cookies.lock().unwrap_or_else(|e| e.into_inner());
        store.deleted.remove(name);
        CookieStore::insert_into(&mut store.pow, name, value);
    }

    pub fn remove_pow_cookie(&self, name: &str) {
        let mut store = self.cookies.lock().unwrap_or_else(|e| e.into_inner());
        CookieStore::remove_from(&mut store.pow, name);
    }

    pub fn clear_pow_cookies(&self) {
        let mut store = self.cookies.lock().unwrap_or_else(|e| e.into_inner());
        store.pow.clear();
    }

    pub fn discard_deleted_cookie(&self, name: &str) {
        let mut store = self.cookies.lock().unwrap_or_else(|e| e.into_inner());
        store.deleted.remove(name);
    }

    pub fn merged_cookies(
        &self,
        extra: Option<&BTreeMap<String, String>>,
        include_pow: bool,
    ) -> BTreeMap<String, String> {
        let store = self.cookies.lock().unwrap_or_else(|e| e.into_inner());
        let mut merged: BTreeMap<String, String> = self
            .base_cookies
            .iter()
            .filter(|(name, _)| !store.deleted.contains(*name))
            .map(|(name, value)| (name.clone(), value.clone()))
            .collect();
        for (name, value) in &store.session {
            merged.insert(name.clone(), value.clone());
        }
        if include_pow {
            for (name, value) in &store.pow {
                merged.insert(name.clone(), value.clone());
            }
        }
        if let Some(extra) = extra {
            for (name, value) in extra {
                merged.insert(name.clone(), value.clone());
            }
        }
        merged
    }

    pub fn cookie_string(&self, include_pow: bool) -> String {
        self.merged_cookies(None, include_pow)
            .into_iter()
            .map(|(name, value)| format!("{name}={value}"))
            .collect::<Vec<_>>()
            .join("; ")
    }

    /// Absorb response `Set-Cookie` headers into the shared task cookie jar.
    pub fn absorb_set_cookies(&self, set_cookie_headers: &[String]) {
        let parsed = parse_set_cookie_headers(set_cookie_headers);
        if parsed.is_empty() {
            return;
        }
        let mut store = self.cookies.lock().unwrap_or_else(|e| e.into_inner());
        for (name, value) in parsed {
            match value {
                None => {
                    CookieStore::remove_from(&mut store.session, &name);
                    CookieStore::remove_from(&mut store.pow, &name);
                    store.deleted.insert(name);
                }
                Some(value) => {
                    if name.len() + value.len() > 4096 {
                        continue;
                    }
                    store.deleted.remove(&name);
                    CookieStore::insert_into(&mut store.session, &name, &value);
                    while store.session.len() > MAX_SESSION_COOKIES {
                        store.session.remove(0);
                    }
                }
            }
        }
    }

    pub async fn sleep_or_cancel(&self, duration: Duration) -> bool {
        self.sleep_cancellable(duration).await
    }

    async fn sleep_cancellable(&self, duration: Duration) -> bool {
        if duration.is_zero() {
            return !self.is_cancelled();
        }
        let deadline = Instant::now() + duration;
        loop {
            if self.is_cancelled() {
                return false;
            }
            let now = Instant::now();
            if now >= deadline {
                return true;
            }
            let remaining = deadline.saturating_duration_since(now);
            let slice = remaining.min(Duration::from_millis(50));
            tokio::time::sleep(slice).await;
        }
    }

    pub fn current_pacing_interval(&self) -> f64 {
        if !self.adaptive_pacing {
            return self.min_request_interval;
        }
        self.pacing
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .current_interval
    }

    fn record_rate_limit_pacing(&self) {
        if !self.adaptive_pacing {
            return;
        }
        let mut pacing = self.pacing.lock().unwrap_or_else(|e| e.into_inner());
        pacing.healthy_streak = 0;
        let next = (pacing.current_interval * 2.0)
            .max(self.min_request_interval)
            .min(ADAPTIVE_PACING_MAX_SECS);
        pacing.current_interval = next;
    }

    /// Acquire an in-flight site permit and claim the next pacing/cooldown slot.
    ///
    /// Acquiring the semaphore *before* inspecting cooldown and pacing ensures
    /// requests that were queued behind `in_flight_sem` always observe any new
    /// 429/403 cooldown or backoff interval triggered by earlier responses.
    /// Whenever waiting is required, the permit is dropped before sleeping so
    /// waiting requests never occupy concurrency slots.
    async fn acquire_dispatch_permit(
        &self,
    ) -> Result<tokio::sync::OwnedSemaphorePermit, RawCallError> {
        loop {
            if self.is_cancelled() {
                return Err(RawCallError::Cancelled);
            }
            let permit = tokio::select! {
                biased;
                _ = self.cancel.cancelled() => return Err(RawCallError::Cancelled),
                permit = self.in_flight_sem.clone().acquire_owned() => match permit {
                    Ok(permit) => permit,
                    Err(_) => return Err(RawCallError::value("HTTP 并发信号量已关闭")),
                },
            };
            let wait_duration = {
                let mut pacing = self.pacing.lock().unwrap_or_else(|e| e.into_inner());
                let now = Instant::now();
                let cooldown = pacing
                    .cooldown_until
                    .map(|until| until.saturating_duration_since(now))
                    .unwrap_or_default();
                let pow_settle = pacing
                    .pow_ready_at
                    .map(|until| until.saturating_duration_since(now))
                    .unwrap_or_default();
                let block = cooldown.max(pow_settle);
                if !block.is_zero() {
                    let stagger = if self.retry_delay_base > 0.0 {
                        rand::thread_rng().gen_range(0.05..0.45)
                    } else {
                        0.0
                    };
                    Some(Duration::from_secs_f64(block.as_secs_f64() + stagger))
                } else if !self.adaptive_pacing && self.min_request_interval <= 0.0 {
                    None
                } else {
                    let interval = if self.adaptive_pacing {
                        pacing.current_interval
                    } else {
                        self.min_request_interval
                    };
                    if interval <= 0.0 {
                        None
                    } else {
                        match pacing.next_dispatch_at {
                            Some(next) if next > now => Some(next.saturating_duration_since(now)),
                            _ => {
                                let jitter = rand::thread_rng().gen_range(0.75..1.25);
                                pacing.next_dispatch_at =
                                    Some(now + Duration::from_secs_f64(interval * jitter));
                                None
                            }
                        }
                    }
                }
            };
            match wait_duration {
                None => return Ok(permit),
                Some(wait) => {
                    drop(permit);
                    if !self.sleep_cancellable(wait).await {
                        return Err(RawCallError::Cancelled);
                    }
                }
            }
        }
    }

    pub(crate) async fn extend_cooldown(
        &self,
        kind: &str,
        retry_num: usize,
        base: f64,
        cap: f64,
    ) -> (f64, usize) {
        let mut pacing = self.pacing.lock().unwrap_or_else(|e| e.into_inner());
        let now = Instant::now();
        let (delay, streak) = if kind == "403" {
            pacing.consecutive_403 += 1;
            let streak = pacing.consecutive_403;
            if base <= 0.0 {
                (0.0, streak)
            } else {
                let level = retry_num.max((streak - 1).min(3));
                let exp = u32::try_from(level + 1).unwrap_or(u32::MAX).min(30);
                let step = (base * f64::from(1u32 << exp)).max(4.0);
                let mut delay = step.min(cap.max(30.0));
                delay += rand::thread_rng().gen_range(0.0..=delay * 0.25);
                (delay, streak)
            }
        } else {
            if kind == "conn" {
                pacing.consecutive_conn_errors += 1;
            }
            let streak = pacing.consecutive_conn_errors;
            if base <= 0.0 {
                (0.0, streak)
            } else {
                let exp = u32::try_from(retry_num).unwrap_or(u32::MAX).min(30);
                let mut delay = (base * f64::from(1u32 << exp)).min(cap);
                if kind == "conn" && streak >= 3 {
                    delay = delay.max((base * 2.0).max(4.0).min(cap.max(15.0)));
                }
                delay += rand::thread_rng().gen_range(0.0..=delay * 0.25);
                (delay, streak)
            }
        };
        if kind != "5xx" {
            let target = now + Duration::from_secs_f64(delay.max(0.0));
            if pacing.cooldown_until.is_none_or(|current| target > current) {
                pacing.cooldown_until = Some(target);
            }
            let wait_s = pacing
                .cooldown_until
                .map(|until| until.saturating_duration_since(now).as_secs_f64())
                .unwrap_or(0.0)
                .max(0.0);
            (wait_s, streak)
        } else {
            // Single-URL 5xx backoff applies to the retrying request only so
            // healthy concurrent requests can immediately reuse its permit.
            (delay.max(0.0), streak)
        }
    }

    fn mark_request_healthy(&self) {
        let mut pacing = self.pacing.lock().unwrap_or_else(|e| e.into_inner());
        pacing.consecutive_403 = 0;
        pacing.consecutive_conn_errors = 0;
        if self.adaptive_pacing && pacing.current_interval > self.min_request_interval {
            pacing.healthy_streak += 1;
            if pacing.healthy_streak >= ADAPTIVE_PACING_HEALTHY_STEP {
                pacing.healthy_streak = 0;
                pacing.current_interval =
                    (pacing.current_interval * 0.85).max(self.min_request_interval);
            }
        }
    }

    fn pow_ready_remaining(&self) -> Duration {
        let pacing = self.pacing.lock().unwrap_or_else(|e| e.into_inner());
        pacing
            .pow_ready_at
            .map(|until| until.saturating_duration_since(Instant::now()))
            .unwrap_or_default()
    }

    fn set_pow_ready_after(&self, duration: Duration) {
        let mut pacing = self.pacing.lock().unwrap_or_else(|e| e.into_inner());
        pacing.pow_ready_at = Some(Instant::now() + duration);
    }

    async fn send_raw(
        &self,
        request: RawHttpRequest,
        use_http1_fallback: bool,
    ) -> Result<RawHttpResponse, SiteHttpError> {
        match &self.transport {
            TaskTransport::Custom(transport) => transport(request).await,
            TaskTransport::Wreq {
                primary,
                http1_fallback,
            } => {
                let client = if use_http1_fallback {
                    http1_fallback.as_ref().unwrap_or(primary)
                } else {
                    primary
                };
                let method = if request.method.eq_ignore_ascii_case("POST") {
                    wreq::Method::POST
                } else {
                    wreq::Method::GET
                };
                let mut builder = client.request(method, &request.url);
                for (name, value) in &request.headers {
                    builder = builder.header(name.as_str(), value.as_str());
                }
                if !request.cookies.is_empty() {
                    let cookie_header = request
                        .cookies
                        .iter()
                        .map(|(name, value)| format!("{name}={value}"))
                        .collect::<Vec<_>>()
                        .join("; ");
                    builder = builder.header(wreq::header::COOKIE, cookie_header);
                }
                if let Some(body) = request.body {
                    builder = builder.body(body);
                }
                let response = match tokio::time::timeout(request.timeout, builder.send()).await {
                    Err(_) => return Err(SiteHttpError::Timeout(request.timeout)),
                    Ok(Err(err)) => return Err(map_request_error(err, request.timeout)),
                    Ok(Ok(response)) => response,
                };
                let status = response.status();
                let headers = response.headers().clone();
                let location = headers
                    .get(wreq::header::LOCATION)
                    .and_then(|value| value.to_str().ok())
                    .map(str::to_owned);
                let set_cookies = headers
                    .get_all(wreq::header::SET_COOKIE)
                    .iter()
                    .filter_map(|value| value.to_str().ok())
                    .map(str::to_owned)
                    .collect();
                let bytes = read_page_bytes(response, request.timeout).await?;
                let text = decode_page(bytes)?;
                Ok(RawHttpResponse {
                    status_code: status.as_u16(),
                    text,
                    final_url: request.url.clone(),
                    location,
                    set_cookies,
                })
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn raw_request(
        &self,
        method: &str,
        url: &str,
        cookies: &BTreeMap<String, String>,
        headers: &BTreeMap<String, String>,
        timeout: Duration,
        data: Option<&[u8]>,
        follow_redirects: bool,
        use_http1_fallback: bool,
    ) -> Result<RawHttpResponse, RawCallError> {
        let mut merged_headers: BTreeMap<String, String> = BTreeMap::new();
        merged_headers.insert("Referer".to_owned(), "https://www.pornhub.com/".to_owned());
        merged_headers.insert("Accept-Language".to_owned(), "en-US,en;q=0.9".to_owned());
        for (name, value) in headers {
            merged_headers.insert(name.clone(), value.clone());
        }
        let has_sec_fetch_site = merged_headers
            .keys()
            .any(|k| k.eq_ignore_ascii_case("sec-fetch-site"));
        if !has_sec_fetch_site
            && let Some(referer) = merged_headers
                .iter()
                .find(|(k, _)| k.eq_ignore_ascii_case("referer"))
                .map(|(_, v)| v.as_str())
            && let (Ok(ref_url), Ok(req_url)) = (Url::parse(referer), Url::parse(url))
            && ref_url.scheme() == req_url.scheme()
            && ref_url.host_str() == req_url.host_str()
            && ref_url.port_or_known_default() == req_url.port_or_known_default()
        {
            merged_headers.insert("sec-fetch-site".to_owned(), "same-origin".to_owned());
        }
        let mut verb = method.to_uppercase();
        let mut current_url = if self.allow_url.is_some() && url.starts_with("http://") {
            match Url::parse(url) {
                Ok(mut parsed) => {
                    let _ = parsed.set_scheme("https");
                    if parsed.port() == Some(80) {
                        let _ = parsed.set_port(None);
                    }
                    parsed.to_string()
                }
                Err(_) => url.to_owned(),
            }
        } else {
            url.to_owned()
        };
        let mut hop_cookies = cookies.clone();
        let mut body_owned: Option<Vec<u8>> = data.map(|bytes| bytes.to_vec());

        for _ in 0..6 {
            if let Some(allow_url) = &self.allow_url
                && !allow_url(&current_url)
            {
                return Err(RawCallError::value("请求地址不在允许范围内"));
            }
            let can_use_cookies = match &self.allow_cookie_url {
                Some(matcher) => matcher(&current_url),
                None => true,
            };
            if verb == "POST" && !can_use_cookies {
                return Err(RawCallError::value("提交地址不在允许范围内"));
            }
            let request_headers: Vec<(String, String)> = if can_use_cookies {
                merged_headers
                    .iter()
                    .map(|(name, value)| (name.clone(), value.clone()))
                    .collect()
            } else {
                merged_headers
                    .iter()
                    .filter(|(name, _)| {
                        let low = name.to_ascii_lowercase();
                        low != "cookie" && low != "authorization"
                    })
                    .map(|(name, value)| (name.clone(), value.clone()))
                    .collect()
            };
            let request_cookies = if can_use_cookies {
                hop_cookies.clone()
            } else {
                BTreeMap::new()
            };
            let raw_request = RawHttpRequest {
                method: verb.clone(),
                url: current_url.clone(),
                cookies: request_cookies,
                headers: request_headers,
                body: body_owned.clone(),
                timeout,
            };
            // Site-level in-flight cap + post-semaphore cooldown/pacing check:
            // permit is held only across `send_raw` and dropped immediately on
            // response, cancel, or cooldown wait.
            let permit = self.acquire_dispatch_permit().await?;
            let result = tokio::select! {
                _ = self.cancel.cancelled() => {
                    drop(permit);
                    return Err(RawCallError::Cancelled);
                }
                result = self.send_raw(raw_request, use_http1_fallback) => result,
            };
            if let Ok(ref resp) = result
                && (resp.status_code == 403 || resp.status_code == 429)
            {
                // Apply rate-limit backoff and a provisional cooldown *before*
                // dropping the semaphore permit so queued requests waking on
                // permit release cannot burst ahead of `extend_cooldown`.
                self.record_rate_limit_pacing();
                if self.max_retries > 0 && self.retry_delay_base > 0.0 {
                    let provisional =
                        Instant::now() + Duration::from_secs_f64(self.retry_delay_base.min(0.25));
                    let mut pacing = self.pacing.lock().unwrap_or_else(|e| e.into_inner());
                    if pacing
                        .cooldown_until
                        .is_none_or(|current| provisional > current)
                    {
                        pacing.cooldown_until = Some(provisional);
                    }
                }
            }
            drop(permit);
            let response = match result {
                Err(SiteHttpError::PageTooLarge) => {
                    return Err(RawCallError::value("页面响应体积超出限制"));
                }
                Ok(response) => response,
                Err(err) => return Err(RawCallError::Transient(err)),
            };
            if response.text.len() > MAX_PAGE_BYTES {
                return Err(RawCallError::value("页面响应体积超出限制"));
            }
            let is_pow_challenge = challenge::is_challenge(&response.text);
            let set_cookies = if can_use_cookies {
                if !is_pow_challenge {
                    self.absorb_set_cookies(&response.set_cookies);
                }
                response.set_cookies.clone()
            } else {
                Vec::new()
            };
            let status = response.status_code;
            let location = response.location.clone();
            if follow_redirects
                && matches!(status, 301 | 302 | 303 | 307 | 308)
                && location
                    .as_deref()
                    .is_some_and(|loc| !loc.trim().is_empty())
                && (verb == "GET" || self.allow_url.is_none())
            {
                let location = location.unwrap_or_default();
                let base = if response.final_url.is_empty() {
                    current_url.as_str()
                } else {
                    response.final_url.as_str()
                };
                let next_url = urljoin(base, &location);
                let scheme_ok = Url::parse(&next_url)
                    .map(|parsed| matches!(parsed.scheme(), "http" | "https"))
                    .unwrap_or(false);
                if !scheme_ok {
                    return Err(RawCallError::Fatal {
                        type_name: "InvalidRedirect",
                        detail: format!("invalid redirect location: {location}"),
                    });
                }
                if let Ok(store) = self.cookies.lock() {
                    for (name, value) in &store.session {
                        hop_cookies.insert(name.clone(), value.clone());
                    }
                    for name in &store.deleted {
                        hop_cookies.remove(name);
                    }
                }
                if verb == "POST" && matches!(status, 301..=303) {
                    verb = "GET".to_owned();
                    body_owned = None;
                }
                current_url = next_url;
                continue;
            }
            return Ok(RawHttpResponse {
                status_code: response.status_code,
                text: response.text,
                final_url: if response.final_url.is_empty() {
                    current_url
                } else {
                    response.final_url
                },
                location: response.location,
                set_cookies,
            });
        }
        Err(RawCallError::value("请求重定向次数过多"))
    }

    pub async fn fetch_with_pow(
        &self,
        url: &str,
        opts: FetchOptions,
    ) -> Result<PowFetchResult, TaskHttpError> {
        let initial_retries = opts.max_retries.unwrap_or(self.max_retries);
        let mut retries_left: i64 = i64::try_from(initial_retries).unwrap_or(i64::MAX);
        let mut challenge_solves = 0usize;
        let verb = opts.method.to_uppercase();
        let mut use_http1_fallback = false;

        loop {
            if retries_left < 0 {
                return Err(TaskHttpError::Message("未知请求错误".to_owned()));
            }
            if self.is_cancelled() {
                return Err(TaskHttpError::Cancelled);
            }
            let generation_before = self.challenge_generation.load(Ordering::SeqCst);
            let merged_cookies = self.merged_cookies(None, true);
            let mut headers = opts.headers.clone();
            if let Some(referer) = &opts.referer {
                headers.insert("Referer".to_owned(), referer.clone());
            }
            let timeout = opts.timeout.unwrap_or(self.timeout);
            let follow_redirects = opts.follow_redirects.unwrap_or(true);

            let raw_result = self
                .raw_request(
                    &verb,
                    url,
                    &merged_cookies,
                    &headers,
                    timeout,
                    opts.body.as_deref(),
                    follow_redirects,
                    use_http1_fallback,
                )
                .await;

            let raw = match raw_result {
                Ok(raw) => raw,
                Err(RawCallError::Cancelled) => return Err(TaskHttpError::Cancelled),
                Err(RawCallError::Transient(err)) => {
                    if self.is_cancelled() {
                        return Err(TaskHttpError::Cancelled);
                    }
                    let err_summary = format_site_error(&err);
                    if retries_left == 0 {
                        self.emit(
                            "WARNING",
                            &format!("{}多次重试仍失败 ({err_summary}): {url}", opts.log_label),
                        );
                        return Err(TaskHttpError::Message(format!("网络错误 ({err_summary})")));
                    }
                    if !use_http1_fallback && is_http2_protocol_error(&err) {
                        use_http1_fallback = true;
                    }
                    let retry_num = (initial_retries as i64 - retries_left).max(0) as usize;
                    let base = opts.retry_delay_base.unwrap_or(self.retry_delay_base);
                    let cap = opts.retry_delay_max.unwrap_or(self.retry_delay_max);
                    let (delay, _) = self.extend_cooldown("conn", retry_num, base, cap).await;
                    let stagger = if base > 0.0 {
                        rand::thread_rng().gen_range(0.0..=base.min(1.0))
                    } else {
                        0.0
                    };
                    let wait_total = delay + stagger;
                    self.emit(
                        "WARNING",
                        &format!(
                            "{}发生可重试错误 ({err_summary})，{wait_total:.1}s 后重试...",
                            opts.log_label
                        ),
                    );
                    if !self
                        .sleep_cancellable(Duration::from_secs_f64(wait_total.max(0.0)))
                        .await
                    {
                        return Err(TaskHttpError::Cancelled);
                    }
                    retries_left -= 1;
                    continue;
                }
                Err(RawCallError::Fatal { type_name, detail }) => {
                    self.emit(
                        "ERROR",
                        &format!("{}发生异常 ({}: {detail})", opts.log_label, type_name),
                    );
                    return Err(TaskHttpError::Message(format!("请求异常 ({type_name})")));
                }
            };

            if challenge::is_challenge(&raw.text) {
                if challenge_solves >= MAX_CHALLENGE_SOLVES {
                    self.emit(
                        "WARNING",
                        &format!(
                            "{} PoW 质询连续 {challenge_solves} 次未通过",
                            opts.log_label
                        ),
                    );
                    return Err(TaskHttpError::Message("PoW 质询未通过".to_owned()));
                }
                let mut solved_here = false;
                let newer_solution = |ctx: &Self| {
                    ctx.challenge_generation.load(Ordering::SeqCst) > generation_before
                        && ctx.has_pow_cookie("KEY")
                };
                if !newer_solution(self) {
                    let _guard = self.challenge_lock.lock().await;
                    if !newer_solution(self) {
                        let solve_started = Instant::now();
                        let challenge_html = raw.text.clone();
                        let solved = tokio::task::spawn_blocking(move || {
                            challenge::solve_challenge(&challenge_html)
                        })
                        .await;
                        let solved_key = match solved {
                            Ok(Ok(key)) => key,
                            Ok(Err(solve_err)) => {
                                self.emit(
                                    "WARNING",
                                    &format!("{} PoW 求解失败: {solve_err}", opts.log_label),
                                );
                                return Err(TaskHttpError::Message("PoW 质询解题失败".to_owned()));
                            }
                            Err(_) => {
                                self.emit(
                                    "WARNING",
                                    &format!("{} PoW 求解失败: solver panicked", opts.log_label),
                                );
                                return Err(TaskHttpError::Message("PoW 质询解题失败".to_owned()));
                            }
                        };
                        let solve_elapsed = solve_started.elapsed().as_secs_f64();
                        let parsed_cookies = parse_set_cookie_headers(&raw.set_cookies);
                        // Absorb any non-PoW session cookies from the winning challenge response
                        // without letting an expired `KEY` clear our fresh solution.
                        let non_pow_headers: Vec<String> = raw
                            .set_cookies
                            .iter()
                            .filter(|raw_hdr| {
                                let name =
                                    raw_hdr.split('=').next().map(str::trim).unwrap_or_default();
                                !name.eq_ignore_ascii_case("key")
                                    && !name.eq_ignore_ascii_case("htjschalref")
                            })
                            .cloned()
                            .collect();
                        self.absorb_set_cookies(&non_pow_headers);
                        self.discard_deleted_cookie("KEY");
                        self.set_pow_cookie("KEY", &solved_key);
                        if let Some(Some(ht_val)) = parsed_cookies.get("htjschalref")
                            && !ht_val.is_empty()
                        {
                            self.discard_deleted_cookie("htjschalref");
                            self.set_pow_cookie("htjschalref", ht_val);
                        }
                        self.challenge_generation.fetch_add(1, Ordering::SeqCst);
                        self.challenge_solve_count.fetch_add(1, Ordering::SeqCst);
                        solved_here = true;
                        if self.retry_delay_base > 0.0 {
                            let jitter = rand::thread_rng().gen_range(0.0..0.4);
                            self.set_pow_ready_after(Duration::from_secs_f64(0.6 + jitter));
                        }
                        self.emit(
                            "INFO",
                            &format!(
                                "{} PoW 质询求解完成，耗时 {:.1}ms",
                                opts.log_label,
                                solve_elapsed * 1000.0
                            ),
                        );
                    }
                }
                if !solved_here {
                    self.challenge_reuse_count.fetch_add(1, Ordering::SeqCst);
                    self.emit(
                        "INFO",
                        &format!("{} 复用并发请求刚解开的 PoW Cookie", opts.log_label),
                    );
                }
                challenge_solves += 1;
                let mut pow_wait = self.pow_ready_remaining().as_secs_f64();
                if !solved_here && self.retry_delay_base > 0.0 {
                    pow_wait += rand::thread_rng().gen_range(0.15..0.85);
                }
                if pow_wait > 0.0
                    && !self
                        .sleep_cancellable(Duration::from_secs_f64(pow_wait))
                        .await
                {
                    return Err(TaskHttpError::Cancelled);
                }
                continue;
            }

            let status_code = raw.status_code;
            if verb == "GET"
                && (status_code == 403 || status_code == 429 || (500..600).contains(&status_code))
                && retries_left > 0
            {
                let retry_num = (initial_retries as i64 - retries_left).max(0) as usize;
                let base = opts.retry_delay_base.unwrap_or(self.retry_delay_base);
                let cap = opts.retry_delay_max.unwrap_or(self.retry_delay_max);
                let kind = if status_code == 403 {
                    "403"
                } else if status_code == 429 {
                    "429"
                } else {
                    "5xx"
                };
                let (delay, streak) = self.extend_cooldown(kind, retry_num, base, cap).await;
                if status_code == 403 && streak >= 2 {
                    self.clear_pow_cookies();
                }
                let stagger = if base > 0.0 {
                    rand::thread_rng().gen_range(0.0..=base.min(1.0))
                } else {
                    0.0
                };
                let wait_total = delay + stagger;
                let hint = if status_code == 403 {
                    "（触发频控冷却）"
                } else {
                    ""
                };
                self.emit(
                    "WARNING",
                    &format!(
                        "{}返回 HTTP {status_code}{hint}，{wait_total:.1}s 后重试...",
                        opts.log_label
                    ),
                );
                if !self
                    .sleep_cancellable(Duration::from_secs_f64(wait_total.max(0.0)))
                    .await
                {
                    return Err(TaskHttpError::Cancelled);
                }
                retries_left -= 1;
                continue;
            }

            if status_code < 400 {
                self.mark_request_healthy();
            }
            if challenge_solves > 0 {
                self.emit(
                    "INFO",
                    &format!(
                        "{}通过 PoW 质询 x{challenge_solves}（本任务累计求解 {} 次，复用 {} 次）",
                        opts.log_label,
                        self.challenge_solve_count(),
                        self.challenge_reuse_count()
                    ),
                );
            }
            return Ok(PowFetchResult {
                text: raw.text,
                final_url: raw.final_url,
                status_code,
                challenge_solves,
                retried: retries_left < i64::try_from(initial_retries).unwrap_or(i64::MAX),
            });
        }
    }

    /// Simple GET request with default options.
    pub async fn get(&self, url: &str) -> Result<PowFetchResult, TaskHttpError> {
        self.fetch_with_pow(url, FetchOptions::get()).await
    }

    /// GET and return the decoded response text.
    pub async fn get_text(&self, url: &str) -> Result<String, TaskHttpError> {
        Ok(self.get(url).await?.text)
    }

    /// POST an `application/x-www-form-urlencoded` body.
    pub async fn post_form(
        &self,
        url: &str,
        form: &[(&str, &str)],
    ) -> Result<PowFetchResult, TaskHttpError> {
        let body = url::form_urlencoded::Serializer::new(String::new())
            .extend_pairs(form.iter().copied())
            .finish();
        let opts = FetchOptions::post()
            .header("Content-Type", "application/x-www-form-urlencoded")
            .body_bytes(body.into_bytes());
        self.fetch_with_pow(url, opts).await
    }

    /// POST a JSON body.
    pub async fn post_json(
        &self,
        url: &str,
        payload: &serde_json::Value,
    ) -> Result<PowFetchResult, TaskHttpError> {
        let body = serde_json::to_vec(payload)
            .map_err(|err| TaskHttpError::Message(format!("请求异常 ({err})")))?;
        let opts = FetchOptions::post()
            .header("Content-Type", "application/json")
            .body_bytes(body);
        self.fetch_with_pow(url, opts).await
    }
}

impl FetchOptions {
    pub fn body_bytes(mut self, body: Vec<u8>) -> Self {
        self.body = Some(body);
        self
    }

    pub fn body_text(mut self, body: impl Into<String>) -> Self {
        self.body = Some(body.into().into_bytes());
        self
    }
}
