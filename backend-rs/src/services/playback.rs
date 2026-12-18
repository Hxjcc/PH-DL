//! Resolve and relay playback sources for history entries.
//!
//! Semantic port of `backend/app/services/playback.py`.

use std::collections::{HashMap, VecDeque};
use std::io::Read;
use std::sync::{Arc, LazyLock, Mutex};
use std::time::{Duration, Instant};

use axum::body::Body;
use axum::http::{HeaderMap, HeaderValue, StatusCode};
use axum::response::Response;
use base64::Engine as _;
use flate2::read::MultiGzDecoder;
use futures_util::StreamExt;
use rand::RngCore;
use regex::Regex;
use serde_json::{Map, Value, json};
use url::Url;
use wreq::redirect::Policy;
use wreq_util::{Emulation, Platform, Profile};

use crate::config::RuntimeSettings;
use crate::error::{AppError, AppResult};
use crate::parsers::client::{
    CancelFlag, SiteHttpError, TaskHttpClientConfig, TaskHttpContext, TaskTransportFn,
};
use crate::parsers::pornhub::video::{
    DetailFetchOptions, MediaSource, fetch_single_video_detail, safe_video_page_url,
};
use crate::parsers::urls::{is_cookie_origin, is_media_url, is_site_url};
use crate::parsers::util::{url_path, urljoin};
use crate::parsers::xhamster::url::is_xhamster_url;

const MAX_PLAYBACK_CLIENTS: usize = 4;
const STREAM_IDLE_TIMEOUT: Duration = Duration::from_secs(25);
const REDIRECTS: [u16; 5] = [301, 302, 303, 307, 308];
const MP4_TYPES: [&str; 4] = [
    "video/mp4",
    "application/mp4",
    "application/octet-stream",
    "binary/octet-stream",
];
const HLS_SEGMENT_TYPES: [&str; 11] = [
    "video/mp4",
    "application/mp4",
    "application/octet-stream",
    "binary/octet-stream",
    "video/mp2t",
    "audio/mp4",
    "audio/aac",
    "video/iso.segment",
    "video/webm",
    "application/vnd.apple.mpegurl",
    "application/x-mpegurl",
];
const MAX_PLAYLIST_BYTES: usize = 4 * 1024 * 1024;
const MAX_HLS_ASSETS: usize = 6_000;
const MAX_PLAYBACK_SESSIONS: usize = 32;
const MAX_PLAYBACK_URL_BYTES: usize = 16 * 1024 * 1024;
const PLAYBACK_ACTIVE_SECONDS: f64 = 90.0;
const PLAYBACK_PRUNE_SECONDS: f64 = 60.0;
const PLAYBACK_IDLE_SECONDS: f64 = 30.0 * 60.0;
const PLAYBACK_MAX_SECONDS: f64 = 4.0 * 60.0 * 60.0;
const DOWNLOAD_USER_AGENT: &str = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/139.0.0.0 Safari/537.36";

pub const NO_CACHE: [(&str, &str); 3] = [
    ("Cache-Control", "private, no-store"),
    ("Pragma", "no-cache"),
    ("Expires", "0"),
];

static VIEWKEY_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"\A[A-Za-z0-9_-]{1,128}\z").expect("viewkey regex"));
static REQUEST_RANGE_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"\Abytes=(?:([0-9]{1,18})-([0-9]{0,18})|-([0-9]{1,18}))\z")
        .expect("request range regex")
});
static REPLY_RANGE_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"\Abytes ([0-9]{1,18})-([0-9]{1,18})/([0-9]{1,18})\z").expect("reply range regex")
});
static CONTENT_RANGE_416_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"\Abytes \*/[0-9]{1,18}\z").expect("416 range regex"));
static HLS_URI_ATTR_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r#"URI="([^"]+)""#).expect("hls uri attr regex"));

pub type PlaybackClock = Arc<dyn Fn() -> f64 + Send + Sync>;
pub type MediaUrlMatcher = Arc<dyn Fn(&str) -> bool + Send + Sync>;

fn default_clock() -> PlaybackClock {
    static START: LazyLock<Instant> = LazyLock::new(Instant::now);
    Arc::new(|| START.elapsed().as_secs_f64())
}

/// Default playback media allowlist matching `_media_url` in `playback.py`.
pub fn is_playback_media_url(url: &str) -> bool {
    is_media_url(url, "pornhub") || is_media_url(url, "xhamster")
}

fn default_media_matcher() -> MediaUrlMatcher {
    Arc::new(is_playback_media_url)
}

#[derive(Debug, Clone, Copy)]
struct RequestedRange {
    start: Option<u64>,
    end: Option<u64>,
    suffix: Option<u64>,
}

#[derive(Debug, Clone)]
struct PlaybackEntry {
    viewkey: String,
    sources: Vec<MediaSource>,
    referer: String,
    cookie: String,
    proxy_url: Option<String>,
    expires_at: f64,
    format: String,
    site: String,
    hls_asset_bytes: usize,
    hls_asset_urls: HashMap<usize, Vec<String>>,
    hls_asset_index: HashMap<usize, HashMap<String, usize>>,
    absolute_expires_at: f64,
    source_url_bytes: usize,
    ticket: Option<String>,
    last_activity: Option<f64>,
    active_requests: usize,
}

#[derive(Default)]
struct PlaybackStore {
    sessions: HashMap<String, PlaybackEntry>,
    order: VecDeque<String>,
    url_bytes: usize,
}

impl PlaybackStore {
    fn move_to_end(&mut self, ticket: &str) {
        if let Some(index) = self.order.iter().position(|item| item == ticket) {
            self.order.remove(index);
        }
        self.order.push_back(ticket.to_owned());
    }

    fn drop_session(&mut self, ticket: &str) {
        if let Some(entry) = self.sessions.remove(ticket) {
            self.url_bytes = self
                .url_bytes
                .saturating_sub(entry.source_url_bytes + entry.hls_asset_bytes);
        }
        self.order.retain(|item| item != ticket);
    }

    fn prune_expired_sessions(&mut self, now: f64) {
        let expired: Vec<String> = self
            .sessions
            .iter()
            .filter(|(_, entry)| entry.expires_at <= now && entry.active_requests == 0)
            .map(|(ticket, _)| ticket.clone())
            .collect();
        for ticket in expired {
            self.drop_session(&ticket);
        }
    }

    fn touch_session(&mut self, ticket: &str, now: f64) {
        if let Some(entry) = self.sessions.get_mut(ticket) {
            entry.last_activity = Some(now);
            entry.expires_at = (now + PLAYBACK_IDLE_SECONDS).min(entry.absolute_expires_at);
        }
        self.move_to_end(ticket);
    }

    fn make_room(
        &mut self,
        size: usize,
        now: f64,
        adding_ticket: bool,
        protected: Option<&str>,
    ) -> AppResult<()> {
        if adding_ticket || self.url_bytes.saturating_add(size) > MAX_PLAYBACK_URL_BYTES {
            self.prune_expired_sessions(now);
        }
        let ticket_limit = MAX_PLAYBACK_SESSIONS.saturating_sub(usize::from(adding_ticket));
        while self.url_bytes.saturating_add(size) > MAX_PLAYBACK_URL_BYTES
            || self.sessions.len() > ticket_limit
        {
            let oldest_idle = self.order.iter().find_map(|ticket| {
                if protected.is_some_and(|protected| protected == ticket.as_str()) {
                    return None;
                }
                let entry = self.sessions.get(ticket)?;
                let idle = entry
                    .last_activity
                    .is_none_or(|last| now - last >= PLAYBACK_ACTIVE_SECONDS);
                if entry.active_requests == 0 && idle {
                    Some(ticket.clone())
                } else {
                    None
                }
            });
            if oldest_idle.is_none() || size > MAX_PLAYBACK_URL_BYTES {
                return Err(AppError::ServiceUnavailable(
                    "播放缓存已满，请稍后重试".to_owned(),
                ));
            }
            if let Some(ticket) = oldest_idle {
                self.drop_session(&ticket);
            }
        }
        Ok(())
    }

    fn asset_snapshot(&self, ticket: &str, index: usize) -> (usize, usize) {
        match self.sessions.get(ticket) {
            Some(entry) => (
                entry.hls_asset_bytes,
                entry.hls_asset_urls.get(&index).map(Vec::len).unwrap_or(0),
            ),
            None => (0, 0),
        }
    }

    fn rollback_assets(
        &mut self,
        ticket: &str,
        index: usize,
        original_bytes: usize,
        original_count: usize,
    ) {
        let mut removed_bytes = 0usize;
        let mut remove_url_bytes = false;
        if let Some(entry) = self.sessions.get_mut(ticket) {
            if let Some(urls) = entry.hls_asset_urls.get_mut(&index) {
                while urls.len() > original_count {
                    if let Some(removed) = urls.pop()
                        && let Some(index_map) = entry.hls_asset_index.get_mut(&index)
                    {
                        index_map.remove(&removed);
                    }
                }
            }
            removed_bytes = entry.hls_asset_bytes.saturating_sub(original_bytes);
            entry.hls_asset_bytes = original_bytes;
            remove_url_bytes = entry.ticket.is_some();
        }
        if remove_url_bytes {
            self.url_bytes = self.url_bytes.saturating_sub(removed_bytes);
        }
    }
}

struct SessionSnapshot {
    ticket: String,
    sources: Vec<MediaSource>,
    referer: String,
    cookie: String,
    proxy_url: Option<String>,
    format: String,
    site: String,
}

struct ActiveRequestGuard {
    inner: Arc<PlaybackInner>,
    ticket: String,
}

impl Drop for ActiveRequestGuard {
    fn drop(&mut self) {
        let now = clock_now(&self.inner);
        let mut store = self
            .inner
            .store
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Some(entry) = store.sessions.get_mut(&self.ticket) {
            entry.active_requests = entry.active_requests.saturating_sub(1);
            entry.last_activity = Some(now);
            entry.expires_at = (now + PLAYBACK_IDLE_SECONDS).min(entry.absolute_expires_at);
            store.move_to_end(&self.ticket);
        }
    }
}

struct UpstreamResources {
    _active: ActiveRequestGuard,
    _permit: tokio::sync::OwnedSemaphorePermit,
}

struct UpstreamResponse {
    response: wreq::Response,
    final_url: String,
    resources: UpstreamResources,
}

struct PlaybackInner {
    store: Mutex<PlaybackStore>,
    clock: Mutex<PlaybackClock>,
    media_url_allowed: Mutex<MediaUrlMatcher>,
    parser_transport: Mutex<Option<TaskTransportFn>>,
    resolve_slots: Arc<tokio::sync::Semaphore>,
    stream_slots: Arc<tokio::sync::Semaphore>,
    clients: Mutex<VecDeque<(Option<String>, wreq::Client)>>,
    shutdown: CancelFlag,
    prune_task: Mutex<Option<tokio::task::JoinHandle<()>>>,
    prune_interval: Mutex<Duration>,
    resolve_timeout: Mutex<Duration>,
}

#[derive(Clone)]
pub struct PlaybackService {
    inner: Arc<PlaybackInner>,
}

impl Default for PlaybackService {
    fn default() -> Self {
        Self::new()
    }
}

fn clock_now(inner: &PlaybackInner) -> f64 {
    let clock = inner
        .clock
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .clone();
    clock()
}

fn set_header_if_valid(headers: &mut HeaderMap, name: &'static str, value: &str) {
    if let Ok(parsed) = HeaderValue::from_str(value) {
        headers.insert(name, parsed);
    }
}

fn apply_no_cache(headers: &mut HeaderMap) {
    for (name, value) in NO_CACHE {
        let lower = name.to_ascii_lowercase();
        // HeaderMap::insert accepts static header names; use HeaderName parsing once.
        if let Ok(header_name) = axum::http::HeaderName::from_bytes(lower.as_bytes()) {
            headers.insert(header_name, HeaderValue::from_static(value));
        }
    }
}

fn playlist_response(body: String) -> Response {
    let mut headers = HeaderMap::new();
    apply_no_cache(&mut headers);
    headers.insert("x-accel-buffering", HeaderValue::from_static("no"));
    headers.insert(
        "cross-origin-resource-policy",
        HeaderValue::from_static("same-origin"),
    );
    headers.insert(
        "content-type",
        HeaderValue::from_static("application/vnd.apple.mpegurl"),
    );
    let mut response = Response::new(Body::from(body));
    *response.status_mut() = StatusCode::OK;
    *response.headers_mut() = headers;
    response
}

fn parse_range(value: Option<&str>) -> AppResult<Option<RequestedRange>> {
    let Some(value) = value else {
        return Ok(None);
    };
    let Some(captures) = REQUEST_RANGE_RE.captures(value) else {
        return Err(AppError::BadRequest("播放范围无效".to_owned()));
    };
    if let Some(start_match) = captures.get(1) {
        let start = start_match
            .as_str()
            .parse::<u64>()
            .map_err(|_| AppError::BadRequest("播放范围无效".to_owned()))?;
        let end = captures
            .get(2)
            .map(|m| m.as_str())
            .filter(|text| !text.is_empty())
            .map(|text| {
                text.parse::<u64>()
                    .map_err(|_| AppError::BadRequest("播放范围无效".to_owned()))
            })
            .transpose()?;
        if end.is_some_and(|end| start > end) {
            return Err(AppError::BadRequest("播放范围无效".to_owned()));
        }
        return Ok(Some(RequestedRange {
            start: Some(start),
            end,
            suffix: None,
        }));
    }
    let suffix_match = captures
        .get(3)
        .ok_or_else(|| AppError::BadRequest("播放范围无效".to_owned()))?;
    let suffix = suffix_match
        .as_str()
        .parse::<u64>()
        .map_err(|_| AppError::BadRequest("播放范围无效".to_owned()))?;
    if suffix == 0 {
        return Err(AppError::BadRequest("播放范围无效".to_owned()));
    }
    Ok(Some(RequestedRange {
        start: None,
        end: None,
        suffix: Some(suffix),
    }))
}

fn valid_content_range(
    value: &str,
    length: Option<&str>,
    requested: Option<&RequestedRange>,
) -> bool {
    let Some(captures) = REPLY_RANGE_RE.captures(value) else {
        return false;
    };
    let Some(requested) = requested else {
        return false;
    };
    let parse = |index: usize| -> Option<u64> { captures.get(index)?.as_str().parse::<u64>().ok() };
    let (Some(start), Some(end), Some(total)) = (parse(1), parse(2), parse(3)) else {
        return false;
    };
    if !(start <= end && end < total) {
        return false;
    }
    if let Some(length) = length {
        if length.is_empty() || !length.bytes().all(|byte| byte.is_ascii_digit()) {
            return false;
        }
        if length.parse::<u64>().ok() != Some(end - start + 1) {
            return false;
        }
    }
    if let Some(suffix) = requested.suffix {
        return start == total.saturating_sub(suffix) && end == total - 1;
    }
    requested.start == Some(start)
        && requested
            .end
            .is_none_or(|requested_end| end <= requested_end)
}

fn collect_allowed_sources(
    candidates: &[MediaSource],
    allowed: &MediaUrlMatcher,
) -> Vec<MediaSource> {
    let mut collected: Vec<MediaSource> = Vec::new();
    for source in candidates {
        if allowed(&source.url)
            && (source.audio_url.is_empty() || allowed(&source.audio_url))
            && !collected
                .iter()
                .any(|existing| existing.quality == source.quality)
        {
            collected.push(source.clone());
        }
    }
    collected
}

fn string_field(record: &Map<String, Value>, key: &str) -> String {
    match record.get(key) {
        Some(Value::String(text)) => text.clone(),
        Some(Value::Number(number)) => number.to_string(),
        Some(Value::Bool(true)) => "True".to_owned(),
        Some(Value::Bool(false)) => "False".to_owned(),
        _ => String::new(),
    }
}

fn encode_token_urlsafe(bytes_len: usize) -> String {
    let mut bytes = vec![0_u8; bytes_len];
    rand::thread_rng().fill_bytes(&mut bytes);
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(bytes)
}

impl PlaybackService {
    pub fn new() -> Self {
        Self {
            inner: Arc::new(PlaybackInner {
                store: Mutex::new(PlaybackStore::default()),
                clock: Mutex::new(default_clock()),
                media_url_allowed: Mutex::new(default_media_matcher()),
                parser_transport: Mutex::new(None),
                resolve_slots: Arc::new(tokio::sync::Semaphore::new(4)),
                stream_slots: Arc::new(tokio::sync::Semaphore::new(12)),
                clients: Mutex::new(VecDeque::new()),
                shutdown: CancelFlag::new(),
                prune_task: Mutex::new(None),
                prune_interval: Mutex::new(Duration::from_secs_f64(PLAYBACK_PRUNE_SECONDS)),
                resolve_timeout: Mutex::new(Duration::from_secs(35)),
            }),
        }
    }

    pub fn with_clock(clock: PlaybackClock) -> Self {
        let service = Self::new();
        service.set_clock(clock);
        service
    }

    pub fn with_media_url_matcher(matcher: MediaUrlMatcher) -> Self {
        let service = Self::new();
        service.set_media_url_matcher(matcher);
        service
    }

    pub fn set_clock(&self, clock: PlaybackClock) {
        *self
            .inner
            .clock
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = clock;
    }

    pub fn set_media_url_matcher(&self, matcher: MediaUrlMatcher) {
        *self
            .inner
            .media_url_allowed
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = matcher;
    }

    pub fn set_parser_transport(&self, transport: Option<TaskTransportFn>) {
        *self
            .inner
            .parser_transport
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = transport;
    }

    pub fn set_resolve_timeout_secs(&self, seconds: f64) {
        *self
            .inner
            .resolve_timeout
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) =
            Duration::from_secs_f64(seconds.max(0.05));
    }

    pub fn set_prune_interval(&self, interval: Duration) {
        *self
            .inner
            .prune_interval
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) =
            interval.max(Duration::from_millis(1));
    }

    pub fn ticket_count(&self) -> usize {
        self.inner
            .store
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .sessions
            .len()
    }

    pub fn pooled_client_count(&self) -> usize {
        self.inner
            .clients
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .len()
    }

    fn now(&self) -> f64 {
        clock_now(&self.inner)
    }

    fn media_matcher(&self) -> MediaUrlMatcher {
        self.inner
            .media_url_allowed
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }

    fn parser_transport(&self) -> Option<TaskTransportFn> {
        self.inner
            .parser_transport
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }

    pub fn start(&self) {
        let mut task = self
            .inner
            .prune_task
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if task.as_ref().is_some_and(|handle| !handle.is_finished()) {
            return;
        }
        let service = self.clone();
        let interval = *self
            .inner
            .prune_interval
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let handle = tokio::spawn(async move {
            loop {
                tokio::time::sleep(interval).await;
                let now = service.now();
                let mut store = service
                    .inner
                    .store
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                store.prune_expired_sessions(now);
            }
        });
        *task = Some(handle);
    }

    pub fn begin_shutdown(&self) {
        self.inner.shutdown.cancel();
        self.inner.stream_slots.close();
        self.inner.resolve_slots.close();
    }

    pub async fn close(&self) {
        self.begin_shutdown();
        let handle = self
            .inner
            .prune_task
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .take();
        if let Some(handle) = handle {
            handle.abort();
            let _ = handle.await;
        }
        {
            let mut store = self
                .inner
                .store
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            let tickets: Vec<String> = store.order.iter().cloned().collect();
            for ticket in tickets {
                store.drop_session(&ticket);
            }
            store.sessions.clear();
            store.order.clear();
            store.url_bytes = 0;
        }
        self.inner
            .clients
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clear();
    }

    fn get_http_client(&self, proxy_url: Option<&str>) -> AppResult<wreq::Client> {
        let cleaned_proxy = proxy_url
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(str::to_owned);
        {
            let mut clients = self
                .inner
                .clients
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            if let Some(index) = clients.iter().position(|(key, _)| *key == cleaned_proxy)
                && let Some((key, client)) = clients.remove(index)
            {
                clients.push_back((key, client.clone()));
                return Ok(client);
            }
        }
        let emulation = Emulation::builder()
            .profile(Profile::Chrome136)
            .platform(Platform::Windows)
            .build();
        let mut builder = wreq::Client::builder()
            .emulation(emulation)
            .redirect(Policy::none())
            .connect_timeout(Duration::from_secs(10))
            .pool_max_size(32)
            .no_gzip()
            .no_brotli()
            .no_deflate()
            .no_zstd();
        builder = match cleaned_proxy.as_deref() {
            Some(proxy) => {
                let parsed = Url::parse(proxy).map_err(|_| {
                    AppError::BadGateway("代理地址配置无效，无法连接视频源".to_owned())
                })?;
                match parsed.scheme() {
                    "http" | "https" | "socks4" | "socks4a" | "socks5" | "socks5h" => {}
                    _ => {
                        return Err(AppError::BadGateway(
                            "代理地址配置无效，无法连接视频源".to_owned(),
                        ));
                    }
                }
                let proxy = wreq::Proxy::all(proxy).map_err(|_| {
                    AppError::BadGateway("代理地址配置无效，无法连接视频源".to_owned())
                })?;
                builder.proxy(proxy)
            }
            None => builder.no_proxy(),
        };
        let client = builder.build().map_err(|_| {
            if cleaned_proxy.is_some() {
                AppError::BadGateway("代理地址配置无效，无法连接视频源".to_owned())
            } else {
                AppError::BadGateway("无法连接视频源，请重新获取播放地址".to_owned())
            }
        })?;
        let mut clients = self
            .inner
            .clients
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if self.inner.shutdown.is_cancelled() {
            return Err(AppError::ServiceUnavailable("播放服务正在关闭".to_owned()));
        }
        clients.retain(|(key, _)| *key != cleaned_proxy);
        if clients.len() >= MAX_PLAYBACK_CLIENTS {
            clients.pop_front();
        }
        clients.push_back((cleaned_proxy, client.clone()));
        Ok(client)
    }

    pub async fn resolve(
        &self,
        record: &Map<String, Value>,
        settings: &RuntimeSettings,
    ) -> AppResult<Value> {
        let viewkey = string_field(record, "viewkey");
        if !VIEWKEY_RE.is_match(&viewkey) {
            return Err(AppError::UnprocessableEntity(
                "这条记录没有可用的视频编号".to_owned(),
            ));
        }
        let recorded = string_field(record, "video_page_url").trim().to_owned();
        let record_site = string_field(record, "site").trim().to_lowercase();
        let page_site = if record_site == "xhamster" || is_xhamster_url(Some(&recorded)) {
            "xhamster"
        } else {
            "pornhub"
        };
        let page = safe_video_page_url(Some(&recorded), page_site, &viewkey);
        let is_xh = record_site == "xhamster" || is_xhamster_url(Some(&page));
        let site = if is_xh { "xhamster" } else { "pornhub" };

        let timeout = settings.request_timeout.min(12.0);
        let mut config = TaskHttpClientConfig::default()
            .cookie_str(if is_xh {
                settings.xh_cookie.clone()
            } else {
                settings.ph_cookie.clone()
            })
            .concurrency(1)
            .timeout_secs(timeout)
            .max_retries(1)
            .site(site);
        if let Some(proxy) = settings.normalized_proxy() {
            config = config.proxy_url(proxy);
        }
        let matcher = self.media_matcher();
        let matcher_clone = matcher.clone();
        config = config.allow_url(move |url| matcher_clone(url));
        if let Some(transport) = self.parser_transport() {
            config = config.transport(transport);
        }
        let selectors = settings.selectors.clone();
        let xh_codec = if is_xh {
            "h264".to_owned()
        } else {
            settings.xh_preferred_codec.clone()
        };
        let resolve_timeout = *self
            .inner
            .resolve_timeout
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let fetch_future = async {
            let _permit =
                self.inner.resolve_slots.acquire().await.map_err(|_| {
                    AppError::ServiceUnavailable("播放请求过多，请稍后重试".to_owned())
                })?;
            let ctx = TaskHttpContext::new(config).map_err(|err| match err {
                SiteHttpError::InvalidProxy(_) => {
                    AppError::BadGateway("代理地址配置无效，无法连接视频源".to_owned())
                }
                other => AppError::BadGateway(settings.redact_diagnostic(&other.to_string())),
            })?;
            let detail_options = DetailFetchOptions::default()
                .skip_dom(true)
                .include_mp4_sources(true)
                .xh_preferred_codec(xh_codec)
                .timeout_secs(timeout);
            let detail = fetch_single_video_detail(&ctx, &page, &selectors, &detail_options).await;
            let cookie = ctx.cookie_string(true);
            Ok::<_, AppError>((detail, cookie))
        };
        let fetch = tokio::select! {
            _ = self.inner.shutdown.cancelled() => {
                return Err(AppError::ServiceUnavailable("播放服务正在关闭".to_owned()));
            }
            result = tokio::time::timeout(resolve_timeout, fetch_future) => result,
        };
        let (detail, cookie) = match fetch {
            Err(_) => {
                return Err(AppError::GatewayTimeout(
                    "获取播放地址超时，请重试".to_owned(),
                ));
            }
            Ok(result) => result?,
        };

        let selected_format;
        let sources;
        if is_xh {
            let hls = collect_allowed_sources(&detail.hls_sources, &matcher);
            if !hls.is_empty() {
                selected_format = "hls";
                sources = hls;
            } else {
                selected_format = "mp4";
                sources = collect_allowed_sources(&detail.mp4_sources, &matcher);
            }
        } else {
            let mp4 = collect_allowed_sources(&detail.mp4_sources, &matcher);
            if !mp4.is_empty() {
                selected_format = "mp4";
                sources = mp4;
            } else {
                let hls = collect_allowed_sources(&detail.hls_sources, &matcher);
                if !hls.is_empty() {
                    selected_format = "hls";
                    sources = hls;
                } else {
                    selected_format = "mp4";
                    sources = Vec::new();
                }
            }
        }
        if sources.is_empty() {
            let reason = detail
                .error
                .filter(|message| !message.is_empty())
                .unwrap_or_else(|| "源站未返回可播放的地址".to_owned());
            return Err(AppError::BadGateway(settings.redact_diagnostic(&reason)));
        }

        let now = self.now();
        let ticket = encode_token_urlsafe(18);
        let source_url_bytes: usize = sources
            .iter()
            .map(|source| source.url.len() + source.audio_url.len())
            .sum();
        let referer = if is_site_url(&detail.referer_url, site, false) {
            detail.referer_url.clone()
        } else {
            page.clone()
        };
        let entry = PlaybackEntry {
            viewkey: viewkey.clone(),
            sources: sources.clone(),
            referer,
            cookie,
            proxy_url: settings.normalized_proxy(),
            expires_at: now + PLAYBACK_IDLE_SECONDS,
            format: selected_format.to_owned(),
            site: site.to_owned(),
            hls_asset_bytes: 0,
            hls_asset_urls: HashMap::new(),
            hls_asset_index: HashMap::new(),
            absolute_expires_at: now + PLAYBACK_MAX_SECONDS,
            source_url_bytes,
            ticket: Some(ticket.clone()),
            last_activity: None,
            active_requests: 0,
        };
        {
            let mut store = self
                .inner
                .store
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            store.make_room(source_url_bytes, now, true, None)?;
            store.sessions.insert(ticket.clone(), entry);
            store.order.push_back(ticket.clone());
            store.url_bytes = store.url_bytes.saturating_add(source_url_bytes);
        }
        let relay_sources: Vec<Value> = sources
            .iter()
            .enumerate()
            .map(|(index, source)| {
                let relay_url = if selected_format == "hls" {
                    format!("/api/videos/{viewkey}/playback/{ticket}/{index}/playlist.m3u8")
                } else {
                    format!("/api/videos/{viewkey}/playback/{ticket}/{index}")
                };
                json!({"quality": source.quality, "relay_url": relay_url})
            })
            .collect();
        Ok(json!({
            "format": selected_format,
            "sources": relay_sources,
        }))
    }

    fn session_snapshot(&self, viewkey: &str, ticket: &str) -> AppResult<SessionSnapshot> {
        let now = self.now();
        let mut store = self
            .inner
            .store
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        store.prune_expired_sessions(now);
        let invalid = store
            .sessions
            .get(ticket)
            .is_none_or(|entry| entry.viewkey != viewkey || entry.absolute_expires_at <= now);
        if invalid {
            return Err(AppError::Gone("播放地址已失效，请重新获取".to_owned()));
        }
        store.touch_session(ticket, now);
        let entry = store
            .sessions
            .get(ticket)
            .ok_or_else(|| AppError::Gone("播放地址已失效，请重新获取".to_owned()))?;
        Ok(SessionSnapshot {
            ticket: ticket.to_owned(),
            sources: entry.sources.clone(),
            referer: entry.referer.clone(),
            cookie: entry.cookie.clone(),
            proxy_url: entry.proxy_url.clone(),
            format: entry.format.clone(),
            site: entry.site.clone(),
        })
    }

    pub async fn stream(
        &self,
        viewkey: &str,
        ticket: &str,
        index: usize,
        byte_range: Option<&str>,
    ) -> AppResult<Response> {
        let snapshot = self.session_snapshot(viewkey, ticket)?;
        if index >= snapshot.sources.len() {
            return Err(AppError::NotFound("没有找到该画质".to_owned()));
        }
        if snapshot.format == "hls" {
            return self.playlist(viewkey, ticket, index).await;
        }
        let url = snapshot.sources[index].url.clone();
        self.relay(
            &snapshot,
            &url,
            byte_range,
            &MP4_TYPES,
            Some("video/mp4"),
            None,
            false,
        )
        .await
    }

    pub async fn playlist(&self, viewkey: &str, ticket: &str, index: usize) -> AppResult<Response> {
        let request = self.load_playlist(viewkey, ticket, index);
        tokio::time::timeout(Duration::from_secs(30), request)
            .await
            .map_err(|_| AppError::GatewayTimeout("播放列表读取超时".to_owned()))?
    }

    async fn load_playlist(
        &self,
        viewkey: &str,
        ticket: &str,
        index: usize,
    ) -> AppResult<Response> {
        let snapshot = self.session_snapshot(viewkey, ticket)?;
        if snapshot.format != "hls" || index >= snapshot.sources.len() {
            return Err(AppError::NotFound("没有找到该画质".to_owned()));
        }
        let source = snapshot.sources[index].clone();
        if !source.audio_url.is_empty() {
            let (original_bytes, original_count) = {
                let store = self
                    .inner
                    .store
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                store.asset_snapshot(ticket, index)
            };
            let registered = (|| -> AppResult<(usize, usize)> {
                let video = self.register_hls_asset(ticket, index, &source.url)?;
                let audio = self.register_hls_asset(ticket, index, &source.audio_url)?;
                Ok((video, audio))
            })();
            let (video, audio) = match registered {
                Ok(pair) => pair,
                Err(err) => {
                    let mut store = self
                        .inner
                        .store
                        .lock()
                        .unwrap_or_else(|poisoned| poisoned.into_inner());
                    store.rollback_assets(ticket, index, original_bytes, original_count);
                    return Err(err);
                }
            };
            let body = format!(
                "#EXTM3U\n#EXT-X-MEDIA:TYPE=AUDIO,GROUP-ID=\"audio\",NAME=\"Audio\",DEFAULT=YES,AUTOSELECT=YES,URI=\"seg/{audio}\"\n#EXT-X-STREAM-INF:BANDWIDTH={},AUDIO=\"audio\"\nseg/{video}\n",
                source.bandwidth.max(1)
            );
            return Ok(playlist_response(body));
        }
        let upstream = self
            .open_upstream(
                &snapshot,
                &source.url,
                None,
                Some(&[("Accept-Encoding", "identity")]),
            )
            .await?;
        if upstream.response.status().as_u16() != 200 {
            return Err(AppError::BadGateway("视频源暂时不可用".to_owned()));
        }
        self.rewrite_playlist(upstream, &snapshot, index, false)
            .await
    }

    pub async fn segment(
        &self,
        viewkey: &str,
        ticket: &str,
        index: usize,
        seg_id: usize,
        byte_range: Option<&str>,
    ) -> AppResult<Response> {
        let snapshot = self.session_snapshot(viewkey, ticket)?;
        if snapshot.format != "hls" || index >= snapshot.sources.len() {
            return Err(AppError::NotFound("没有找到该画质".to_owned()));
        }
        let assets = {
            let store = self
                .inner
                .store
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            store
                .sessions
                .get(ticket)
                .and_then(|entry| entry.hls_asset_urls.get(&index))
                .cloned()
                .unwrap_or_default()
        };
        if seg_id >= assets.len() {
            return Err(AppError::NotFound("没有找到该播放分片".to_owned()));
        }
        let source = snapshot.sources[index].clone();
        let url = assets[seg_id].clone();
        let is_playlist =
            !source.audio_url.is_empty() && (url == source.url || url == source.audio_url);
        let relay = self.relay(
            &snapshot,
            &url,
            byte_range,
            &HLS_SEGMENT_TYPES,
            None,
            Some(index),
            is_playlist,
        );
        // Nested playlists are identified only after receiving upstream headers.
        tokio::time::timeout(Duration::from_secs(30), relay)
            .await
            .map_err(|_| AppError::GatewayTimeout("播放分片读取超时".to_owned()))?
    }

    fn register_hls_asset(&self, ticket: &str, index: usize, url: &str) -> AppResult<usize> {
        let now = self.now();
        let mut store = self
            .inner
            .store
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let (existing, size, asset_bytes, urls_len, ticket_active) = {
            let Some(entry) = store.sessions.get(ticket) else {
                return Err(AppError::Gone("播放地址已失效，请重新获取".to_owned()));
            };
            let existing = entry
                .hls_asset_index
                .get(&index)
                .and_then(|index_map| index_map.get(url))
                .copied();
            let urls_len = entry.hls_asset_urls.get(&index).map(Vec::len).unwrap_or(0);
            (
                existing,
                url.len(),
                entry.hls_asset_bytes,
                urls_len,
                entry.ticket.is_some(),
            )
        };
        if let Some(existing) = existing {
            return Ok(existing);
        }
        if urls_len >= MAX_HLS_ASSETS || asset_bytes.saturating_add(size) > MAX_PLAYLIST_BYTES {
            return Err(AppError::BadGateway("播放列表分片数量超出限制".to_owned()));
        }
        store.make_room(size, now, false, Some(ticket))?;
        let Some(entry) = store.sessions.get_mut(ticket) else {
            return Err(AppError::Gone("播放地址已失效，请重新获取".to_owned()));
        };
        if let Some(existing) = entry
            .hls_asset_index
            .get(&index)
            .and_then(|index_map| index_map.get(url))
            .copied()
        {
            return Ok(existing);
        }
        let urls = entry.hls_asset_urls.entry(index).or_default();
        let seg_id = urls.len();
        urls.push(url.to_owned());
        entry
            .hls_asset_index
            .entry(index)
            .or_default()
            .insert(url.to_owned(), seg_id);
        entry.hls_asset_bytes = entry.hls_asset_bytes.saturating_add(size);
        if ticket_active {
            store.url_bytes = store.url_bytes.saturating_add(size);
        }
        Ok(seg_id)
    }

    fn rollback_hls_assets(
        &self,
        ticket: &str,
        index: usize,
        original_bytes: usize,
        original_count: usize,
    ) {
        let mut store = self
            .inner
            .store
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        store.rollback_assets(ticket, index, original_bytes, original_count);
    }

    fn begin_active_request(&self, ticket: &str) -> ActiveRequestGuard {
        let mut store = self
            .inner
            .store
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Some(entry) = store.sessions.get_mut(ticket) {
            entry.active_requests = entry.active_requests.saturating_add(1);
        }
        ActiveRequestGuard {
            inner: self.inner.clone(),
            ticket: ticket.to_owned(),
        }
    }

    async fn open_upstream(
        &self,
        snapshot: &SessionSnapshot,
        url: &str,
        byte_range: Option<&str>,
        extra_headers: Option<&[(&str, &str)]>,
    ) -> AppResult<UpstreamResponse> {
        let active = self.begin_active_request(&snapshot.ticket);
        let permit = match tokio::time::timeout(
            Duration::from_secs(6),
            self.inner.stream_slots.clone().acquire_owned(),
        )
        .await
        {
            Ok(Ok(permit)) => permit,
            Ok(Err(_)) | Err(_) => {
                return Err(AppError::ServiceUnavailable(
                    "播放请求过多，请稍后重试".to_owned(),
                ));
            }
        };
        let client = self.get_http_client(snapshot.proxy_url.as_deref())?;
        let matcher = self.media_matcher();
        let mut current_url = url.to_owned();
        let mut final_url = String::new();
        let mut upstream: Option<wreq::Response> = None;
        for _ in 0..5 {
            if !matcher(&current_url) {
                return Err(AppError::BadGateway(
                    "源站返回了不受支持的播放地址".to_owned(),
                ));
            }
            let mut builder = client
                .request(wreq::Method::GET, &current_url)
                .header("User-Agent", DOWNLOAD_USER_AGENT)
                .header("Accept-Language", "en-US,en;q=0.9")
                .header("Accept-Encoding", "identity")
                .header("Referer", snapshot.referer.as_str());
            if let Some(extra_headers) = extra_headers {
                for (name, value) in extra_headers {
                    builder = builder.header(*name, *value);
                }
            }
            if let Some(range) = byte_range {
                builder = builder.header("Range", range);
            }
            if !snapshot.cookie.is_empty() && is_cookie_origin(&current_url, &snapshot.site) {
                builder = builder.header("Cookie", snapshot.cookie.as_str());
            }
            let sent = tokio::select! {
                _ = self.inner.shutdown.cancelled() => {
                    return Err(AppError::ServiceUnavailable("播放服务正在关闭".to_owned()));
                }
                result = tokio::time::timeout(Duration::from_secs(25), builder.send()) => result,
            };
            let response = match sent {
                Ok(Ok(response)) => response,
                Ok(Err(_)) | Err(_) => {
                    return Err(AppError::BadGateway(
                        "无法连接视频源，请重新获取播放地址".to_owned(),
                    ));
                }
            };
            let status = response.status().as_u16();
            if !REDIRECTS.contains(&status) {
                final_url = current_url;
                upstream = Some(response);
                break;
            }
            let location = response
                .headers()
                .get(wreq::header::LOCATION)
                .and_then(|value| value.to_str().ok())
                .map(str::to_owned);
            let Some(location) = location else {
                return Err(AppError::BadGateway("源站的播放跳转无效".to_owned()));
            };
            let next = Url::parse(&current_url)
                .ok()
                .and_then(|base| base.join(&location).ok())
                .map(|url| url.to_string());
            let Some(next) = next else {
                return Err(AppError::BadGateway("源站的播放跳转无效".to_owned()));
            };
            current_url = next;
        }
        let Some(response) = upstream else {
            return Err(AppError::BadGateway("视频源跳转次数过多".to_owned()));
        };
        if matches!(response.status().as_u16(), 401 | 403 | 404 | 410) {
            return Err(AppError::Gone("视频源拒绝了此地址，请重新获取".to_owned()));
        }
        Ok(UpstreamResponse {
            response,
            final_url,
            resources: UpstreamResources {
                _active: active,
                _permit: permit,
            },
        })
    }

    #[allow(clippy::too_many_arguments)]
    async fn relay(
        &self,
        snapshot: &SessionSnapshot,
        url: &str,
        byte_range: Option<&str>,
        allowed_types: &[&str],
        forced_media_type: Option<&str>,
        playlist_index: Option<usize>,
        is_playlist: bool,
    ) -> AppResult<Response> {
        let requested = parse_range(byte_range)?;
        let upstream = self.open_upstream(snapshot, url, byte_range, None).await?;
        let status = upstream.response.status().as_u16();
        if status == 416 {
            let reply_range = upstream
                .response
                .headers()
                .get(wreq::header::CONTENT_RANGE)
                .and_then(|value| value.to_str().ok())
                .unwrap_or("")
                .to_owned();
            let mut headers = HeaderMap::new();
            apply_no_cache(&mut headers);
            if CONTENT_RANGE_416_RE.is_match(&reply_range) {
                set_header_if_valid(&mut headers, "content-range", &reply_range);
            }
            let mut response = Response::new(Body::empty());
            *response.status_mut() = StatusCode::from_u16(416).unwrap_or(StatusCode::BAD_REQUEST);
            *response.headers_mut() = headers;
            return Ok(response);
        }
        if !matches!(status, 200 | 206) {
            return Err(AppError::BadGateway("视频源暂时不可用".to_owned()));
        }
        let content_type = upstream
            .response
            .headers()
            .get(wreq::header::CONTENT_TYPE)
            .and_then(|value| value.to_str().ok())
            .unwrap_or("")
            .split(';')
            .next()
            .unwrap_or("")
            .trim()
            .to_lowercase();
        if let Some(playlist_index) = playlist_index {
            let playlist_like = is_playlist
                || matches!(
                    content_type.as_str(),
                    "application/vnd.apple.mpegurl" | "application/x-mpegurl"
                )
                || url_path(&upstream.final_url)
                    .to_lowercase()
                    .ends_with(".m3u8");
            if playlist_like {
                if status != 200 {
                    return Err(AppError::BadGateway(
                        "视频源返回了不完整的播放列表".to_owned(),
                    ));
                }
                return self
                    .rewrite_playlist(upstream, snapshot, playlist_index, true)
                    .await;
            }
        }
        let encoding = upstream
            .response
            .headers()
            .get(wreq::header::CONTENT_ENCODING)
            .and_then(|value| value.to_str().ok())
            .unwrap_or("identity")
            .trim()
            .to_lowercase();
        let length = upstream
            .response
            .headers()
            .get(wreq::header::CONTENT_LENGTH)
            .and_then(|value| value.to_str().ok())
            .map(str::to_owned);
        if !allowed_types.contains(&content_type.as_str())
            || !matches!(encoding.as_str(), "" | "identity")
        {
            return Err(AppError::BadGateway(
                "视频源没有返回可播放的媒体数据".to_owned(),
            ));
        }
        if status == 206 {
            let content_range = upstream
                .response
                .headers()
                .get(wreq::header::CONTENT_RANGE)
                .and_then(|value| value.to_str().ok())
                .unwrap_or("");
            if !valid_content_range(content_range, length.as_deref(), requested.as_ref()) {
                return Err(AppError::BadGateway(
                    "视频源返回了无效的播放范围".to_owned(),
                ));
            }
        }
        let mut headers = HeaderMap::new();
        apply_no_cache(&mut headers);
        headers.insert("x-accel-buffering", HeaderValue::from_static("no"));
        headers.insert(
            "cross-origin-resource-policy",
            HeaderValue::from_static("same-origin"),
        );
        for (name, header_name) in [
            (wreq::header::ACCEPT_RANGES, "accept-ranges"),
            (wreq::header::CONTENT_LENGTH, "content-length"),
            (wreq::header::CONTENT_RANGE, "content-range"),
        ] {
            if let Some(value) = upstream
                .response
                .headers()
                .get(name)
                .and_then(|value| value.to_str().ok())
            {
                set_header_if_valid(&mut headers, header_name, value);
            }
        }
        if status == 206 && !headers.contains_key("accept-ranges") {
            headers.insert("accept-ranges", HeaderValue::from_static("bytes"));
        }
        let media_type = forced_media_type
            .filter(|value| !value.is_empty())
            .map(str::to_owned)
            .or_else(|| (!content_type.is_empty()).then(|| content_type.clone()))
            .unwrap_or_else(|| "application/octet-stream".to_owned());
        set_header_if_valid(&mut headers, "content-type", &media_type);
        let status_code = StatusCode::from_u16(status).unwrap_or(StatusCode::OK);
        let UpstreamResponse {
            response: upstream_response,
            resources,
            ..
        } = upstream;
        let shutdown = self.inner.shutdown.clone();
        let state = (upstream_response.bytes_stream(), resources, shutdown);
        let stream = futures_util::stream::try_unfold(
            state,
            |(mut upstream, resources, shutdown)| async move {
                let next = tokio::select! {
                    biased;
                    _ = shutdown.cancelled() => return Ok(None),
                    result = tokio::time::timeout(STREAM_IDLE_TIMEOUT, upstream.next()) => {
                        result.map_err(|_| std::io::Error::from(std::io::ErrorKind::TimedOut))?
                    }
                };
                match next {
                    Some(Ok(bytes)) => Ok(Some((bytes.to_vec(), (upstream, resources, shutdown)))),
                    Some(Err(err)) => Err(std::io::Error::other(err.without_uri().to_string())),
                    None => Ok(None),
                }
            },
        );
        let mut response = Response::new(Body::from_stream(stream));
        *response.status_mut() = status_code;
        *response.headers_mut() = headers;
        Ok(response)
    }

    async fn rewrite_playlist(
        &self,
        upstream: UpstreamResponse,
        snapshot: &SessionSnapshot,
        index: usize,
        nested: bool,
    ) -> AppResult<Response> {
        let UpstreamResponse {
            response,
            final_url,
            resources: _resources,
        } = upstream;
        let encoding = response
            .headers()
            .get(wreq::header::CONTENT_ENCODING)
            .and_then(|value| value.to_str().ok())
            .unwrap_or("identity")
            .trim()
            .to_lowercase();
        let read_future = async {
            let mut raw: Vec<u8> = Vec::new();
            let mut stream = response.bytes_stream();
            while let Some(chunk) = stream.next().await {
                let chunk =
                    chunk.map_err(|_| AppError::BadGateway("无法完整读取播放列表".to_owned()))?;
                if raw.len().saturating_add(chunk.len()) > MAX_PLAYLIST_BYTES {
                    return Err(AppError::BadGateway("播放列表体积异常".to_owned()));
                }
                raw.extend_from_slice(&chunk);
            }
            Ok::<Vec<u8>, AppError>(raw)
        };
        let read = tokio::select! {
            _ = self.inner.shutdown.cancelled() => {
                return Err(AppError::ServiceUnavailable("播放服务正在关闭".to_owned()));
            }
            result = tokio::time::timeout(Duration::from_secs(30), read_future) => result,
        };
        let mut raw = match read {
            Err(_) => {
                return Err(AppError::BadGateway("无法完整读取播放列表".to_owned()));
            }
            Ok(result) => result?,
        };
        if encoding == "gzip" {
            let mut decoder = MultiGzDecoder::new(std::io::Cursor::new(raw.as_slice()));
            let mut decoded = Vec::new();
            if decoder
                .by_ref()
                .take((MAX_PLAYLIST_BYTES + 1) as u64)
                .read_to_end(&mut decoded)
                .is_err()
            {
                return Err(AppError::BadGateway("无法解码播放列表".to_owned()));
            }
            if decoded.len() > MAX_PLAYLIST_BYTES {
                return Err(AppError::BadGateway("播放列表体积异常".to_owned()));
            }
            raw = decoded;
        } else if !encoding.is_empty() && encoding != "identity" {
            return Err(AppError::BadGateway(
                "视频源返回了不受支持的编码格式".to_owned(),
            ));
        }
        let text_bytes = if raw.starts_with(&[0xEF, 0xBB, 0xBF]) {
            &raw[3..]
        } else {
            raw.as_slice()
        };
        let text = String::from_utf8_lossy(text_bytes).into_owned();
        if !text.trim_start().starts_with("#EXTM3U") {
            return Err(AppError::BadGateway(
                "视频源没有返回有效的 HLS 播放列表".to_owned(),
            ));
        }

        let (original_bytes, original_count) = {
            let store = self
                .inner
                .store
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            store.asset_snapshot(&snapshot.ticket, index)
        };
        let matcher = self.media_matcher();
        let rewritten = (|| -> AppResult<Vec<String>> {
            let mut rewritten_lines: Vec<String> = Vec::new();
            for line in text.lines() {
                let stripped = line.trim();
                if stripped.is_empty() {
                    rewritten_lines.push(String::new());
                    continue;
                }
                let rewrite_uri = |raw_uri: &str| -> AppResult<String> {
                    let resolved = urljoin(&final_url, raw_uri.trim());
                    if !matcher(&resolved) {
                        return Err(AppError::BadGateway(
                            "源站返回了不受支持的播放分片地址".to_owned(),
                        ));
                    }
                    let seg_id = self.register_hls_asset(&snapshot.ticket, index, &resolved)?;
                    Ok(if nested {
                        seg_id.to_string()
                    } else {
                        format!("seg/{seg_id}")
                    })
                };
                if stripped.starts_with('#') {
                    if stripped.contains("URI=\"") {
                        let mut replaced = String::new();
                        let mut last_end = 0usize;
                        for captures in HLS_URI_ATTR_RE.captures_iter(stripped) {
                            let Some(full) = captures.get(0) else {
                                continue;
                            };
                            replaced.push_str(&stripped[last_end..full.start()]);
                            let rewritten =
                                rewrite_uri(captures.get(1).map(|m| m.as_str()).unwrap_or(""))?;
                            replaced.push_str(&format!("URI=\"{rewritten}\""));
                            last_end = full.end();
                        }
                        replaced.push_str(&stripped[last_end..]);
                        rewritten_lines.push(replaced);
                    } else {
                        rewritten_lines.push(stripped.to_owned());
                    }
                } else {
                    rewritten_lines.push(rewrite_uri(stripped)?);
                }
            }
            Ok(rewritten_lines)
        })();
        let rewritten_lines = match rewritten {
            Ok(lines) => lines,
            Err(err) => {
                self.rollback_hls_assets(&snapshot.ticket, index, original_bytes, original_count);
                return Err(err);
            }
        };
        Ok(playlist_response(format!(
            "{}\n",
            rewritten_lines.join("\n")
        )))
    }
}

#[cfg(test)]
mod client_cache_tests {
    use super::*;

    #[tokio::test]
    async fn proxy_clients_evict_the_least_recently_used_entry() {
        let service = PlaybackService::new();
        service.get_http_client(None).unwrap();
        for port in 1..MAX_PLAYBACK_CLIENTS {
            let proxy = format!("http://127.0.0.1:{port}");
            service.get_http_client(Some(&proxy)).unwrap();
        }
        service.get_http_client(None).unwrap();
        service
            .get_http_client(Some("http://127.0.0.1:8080"))
            .unwrap();
        assert_eq!(service.pooled_client_count(), MAX_PLAYBACK_CLIENTS);
        {
            let clients = service.inner.clients.lock().unwrap();
            assert!(clients.iter().any(|(key, _)| key.is_none()));
            assert!(
                !clients
                    .iter()
                    .any(|(key, _)| key.as_deref() == Some("http://127.0.0.1:1"))
            );
        }
        service.close().await;
        assert_eq!(service.pooled_client_count(), 0);
    }
}
