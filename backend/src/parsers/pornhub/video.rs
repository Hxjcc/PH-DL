//! Read the PornHub player configuration and resolve media sources.
//!
//! Semantic port of `backend/app/parsers/video.py`.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{LazyLock, Mutex};
use std::time::Duration;

use regex::Regex;
use scraper::ElementRef;
use serde_json::{Map, Value};

use crate::config::SelectorSettings;
use crate::parsers::client::{FetchOptions, TaskHttpContext};
use crate::parsers::html::{
    collapse_whitespace, element_text, parse_document, parse_selector, select_one,
};
use crate::parsers::pornhub::target::{SubscribeAction, extract_subscribe_action};
use crate::parsers::urls::is_site_url;
use crate::parsers::util::{basename, raw_path_parts, urljoin};
use crate::parsers::xhamster::url::{
    build_xhamster_video_page_url, extract_xhamster_viewkey, is_xhamster_url,
};
use crate::services::filename::{extract_date_from_cdn_url, normalize_published_date};

static FLASHVARS_START_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"var\s+flashvars_\d+\s*=\s*\{").expect("flashvars start regex"));
static JSONLD_SCRIPT_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r#"(?is)<script[^>]+type=["']application/ld\+json["'][^>]*>(.*?)</script>"#)
        .expect("jsonld regex")
});
static SUBMITTED_DATE_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?i)Submitted:\s*(\d{1,2}/\d{1,2}/\d{4})").expect("submitted date regex")
});
static ISO_DURATION_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?i)\APT(?:(\d+)H)?(?:(\d+)M)?(?:(\d+)S)?\z").expect("iso duration regex")
});
static PH_NOTICE_BLOCK_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(
        r#"(?is)<div[^>]*class=["'][^"']*\b(?:removed|video-notice|geoBlocked|videoUnavailable)\b[^"']*["'][^>]*>(.*?)</div>"#,
    )
    .expect("notice block regex")
});
static PH_TITLE_TAG_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"(?is)<title[^>]*>(.*?)</title>").expect("title tag regex"));
static HTML_TAG_STRIP_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"<[^>]+>").expect("tag strip regex"));
static VIEWKEY_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?:viewkey=|/embed/|/shorties/)([a-zA-Z0-9]+)").expect("viewkey regex")
});
static GENERIC_VAR_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"(?s)var\s+\w+\s*=\s*(\{.*?\});").expect("generic var regex"));

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MediaSource {
    pub url: String,
    pub quality: String,
    pub audio_url: String,
    pub bandwidth: u64,
}

impl MediaSource {
    pub fn new(url: impl Into<String>, quality: impl Into<String>) -> Self {
        Self {
            url: url.into(),
            quality: quality.into(),
            audio_url: String::new(),
            bandwidth: 0,
        }
    }

    pub fn with_audio(
        url: impl Into<String>,
        quality: impl Into<String>,
        audio_url: impl Into<String>,
        bandwidth: u64,
    ) -> Self {
        Self {
            url: url.into(),
            quality: quality.into(),
            audio_url: audio_url.into(),
            bandwidth,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VideoDetail {
    pub viewkey: String,
    pub title: String,
    pub page_url: String,
    pub referer_url: String,
    pub download_url: Option<String>,
    pub quality: String,
    pub video_format: String,
    pub uploader_username: String,
    pub uploader_type: String,
    pub uploader_display_name: String,
    pub uploader_avatar_url: String,
    pub page_num: i64,
    pub item_num: i64,
    pub error: Option<String>,
    pub filtered_out: bool,
    /// True when the video exists but can only be played on-site (for
    /// example an xHamster source with a separate audio track that the
    /// downloader cannot mux). Such details are kept as skipped items and
    /// must never be queued for download.
    pub download_unsupported: bool,
    pub mp4_sources: Vec<MediaSource>,
    pub hls_sources: Vec<MediaSource>,
    pub published_at: String,
    pub duration_seconds: i64,
    pub subscribe_action: Option<SubscribeAction>,
}

impl Default for VideoDetail {
    fn default() -> Self {
        Self {
            viewkey: String::new(),
            title: String::new(),
            page_url: String::new(),
            referer_url: String::new(),
            download_url: None,
            quality: String::new(),
            video_format: "mp4".to_owned(),
            uploader_username: String::new(),
            uploader_type: "model".to_owned(),
            uploader_display_name: String::new(),
            uploader_avatar_url: String::new(),
            page_num: 0,
            item_num: 0,
            error: None,
            filtered_out: false,
            download_unsupported: false,
            mp4_sources: Vec::new(),
            hls_sources: Vec::new(),
            published_at: String::new(),
            duration_seconds: 0,
            subscribe_action: None,
        }
    }
}

#[derive(Debug, Clone)]
pub struct DetailFetchOptions {
    pub preferred_qualities: Option<BTreeSet<String>>,
    pub include_keywords: Option<BTreeSet<String>>,
    pub exclude_keywords: Option<BTreeSet<String>>,
    pub uploader_hint: Option<(String, String)>,
    pub skip_dom: bool,
    pub include_mp4_sources: bool,
    /// Set by callers that are going to download the returned media. In
    /// download context xHamster details that only offer a separate-audio
    /// HLS source return an explicit unsupported result instead of a
    /// download URL that would fail in the HLS downloader. Playback paths
    /// keep the default (`false`) and still receive the master playlist.
    pub download_context: bool,
    pub xh_preferred_codec: String,
    pub page_num: i64,
    pub item_num: i64,
    pub timeout: Option<f64>,
    pub excluded_hls_hosts: BTreeSet<String>,
    pub excluded_hls_urls: BTreeSet<String>,
}

impl Default for DetailFetchOptions {
    fn default() -> Self {
        Self {
            preferred_qualities: None,
            include_keywords: None,
            exclude_keywords: None,
            uploader_hint: None,
            skip_dom: false,
            include_mp4_sources: false,
            download_context: false,
            xh_preferred_codec: "h264".to_owned(),
            page_num: 0,
            item_num: 0,
            timeout: None,
            excluded_hls_hosts: BTreeSet::new(),
            excluded_hls_urls: BTreeSet::new(),
        }
    }
}

impl DetailFetchOptions {
    pub fn preferred_qualities(mut self, qualities: BTreeSet<String>) -> Self {
        self.preferred_qualities = Some(qualities);
        self
    }

    pub fn preferred_qualities_strs<I, S>(mut self, qualities: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        self.preferred_qualities = Some(
            qualities
                .into_iter()
                .map(|quality| quality.as_ref().to_owned())
                .collect(),
        );
        self
    }

    pub fn include_keywords(mut self, keywords: BTreeSet<String>) -> Self {
        self.include_keywords = Some(keywords);
        self
    }

    pub fn exclude_keywords(mut self, keywords: BTreeSet<String>) -> Self {
        self.exclude_keywords = Some(keywords);
        self
    }

    pub fn uploader_hint(
        mut self,
        username: impl Into<String>,
        target_type: impl Into<String>,
    ) -> Self {
        self.uploader_hint = Some((username.into(), target_type.into()));
        self
    }

    pub fn skip_dom(mut self, skip: bool) -> Self {
        self.skip_dom = skip;
        self
    }

    pub fn include_mp4_sources(mut self, include: bool) -> Self {
        self.include_mp4_sources = include;
        self
    }

    pub fn download_context(mut self, enabled: bool) -> Self {
        self.download_context = enabled;
        self
    }

    pub fn xh_preferred_codec(mut self, codec: impl Into<String>) -> Self {
        self.xh_preferred_codec = codec.into();
        self
    }

    pub fn page_num(mut self, page_num: i64) -> Self {
        self.page_num = page_num;
        self
    }

    pub fn item_num(mut self, item_num: i64) -> Self {
        self.item_num = item_num;
        self
    }

    pub fn excluded_hls_hosts(mut self, hosts: BTreeSet<String>) -> Self {
        self.excluded_hls_hosts = hosts;
        self
    }

    pub fn excluded_hls_urls(mut self, urls: BTreeSet<String>) -> Self {
        self.excluded_hls_urls = urls;
        self
    }

    pub fn timeout_secs(mut self, timeout: f64) -> Self {
        self.timeout = Some(timeout);
        self
    }
}

pub fn truthy_value_string(value: Option<&Value>) -> String {
    match value {
        None | Some(Value::Null) | Some(Value::Bool(false)) => String::new(),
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

pub fn value_is_truthy(value: Option<&Value>) -> bool {
    match value {
        None | Some(Value::Null) => false,
        Some(Value::Bool(flag)) => *flag,
        Some(Value::Number(number)) => number.as_f64().is_some_and(|n| n != 0.0),
        Some(Value::String(text)) => !text.is_empty(),
        Some(Value::Array(items)) => !items.is_empty(),
        Some(Value::Object(map)) => !map.is_empty(),
    }
}

/// Parse `MM:SS`, `HH:MM:SS`, ISO-8601 `PT..`, or numeric seconds into an
/// integer.
pub trait DurationLike {
    fn parse_duration_like(&self) -> i64;
}

fn parse_duration_text(text: &str) -> i64 {
    let text = text.trim();
    if text.is_empty() {
        return 0;
    }
    if text.bytes().all(|byte| byte.is_ascii_digit()) {
        return text.parse::<i64>().unwrap_or(0).max(0);
    }
    if let Some(captures) = ISO_DURATION_RE.captures(text)
        && (captures.get(1).is_some() || captures.get(2).is_some() || captures.get(3).is_some())
    {
        let hours = captures
            .get(1)
            .and_then(|m| m.as_str().parse::<i64>().ok())
            .unwrap_or(0);
        let minutes = captures
            .get(2)
            .and_then(|m| m.as_str().parse::<i64>().ok())
            .unwrap_or(0);
        let seconds = captures
            .get(3)
            .and_then(|m| m.as_str().parse::<i64>().ok())
            .unwrap_or(0);
        return (hours * 3600 + minutes * 60 + seconds).max(0);
    }
    if text.contains(':') {
        let parts: Vec<&str> = text.split(':').collect();
        if (2..=3).contains(&parts.len())
            && parts.iter().all(|part| {
                !part.trim().is_empty() && part.trim().bytes().all(|b| b.is_ascii_digit())
            })
        {
            let nums: Vec<i64> = parts
                .iter()
                .map(|part| part.trim().parse::<i64>().unwrap_or(0))
                .collect();
            if nums.len() == 2 {
                return (nums[0] * 60 + nums[1]).max(0);
            }
            return (nums[0] * 3600 + nums[1] * 60 + nums[2]).max(0);
        }
    }
    0
}

impl DurationLike for str {
    fn parse_duration_like(&self) -> i64 {
        parse_duration_text(self)
    }
}

impl DurationLike for &str {
    fn parse_duration_like(&self) -> i64 {
        parse_duration_text(self)
    }
}

impl DurationLike for String {
    fn parse_duration_like(&self) -> i64 {
        parse_duration_text(self)
    }
}

impl DurationLike for &String {
    fn parse_duration_like(&self) -> i64 {
        parse_duration_text(self)
    }
}

impl DurationLike for i64 {
    fn parse_duration_like(&self) -> i64 {
        (*self).max(0)
    }
}

impl DurationLike for u64 {
    fn parse_duration_like(&self) -> i64 {
        i64::try_from(*self).unwrap_or(i64::MAX)
    }
}

impl DurationLike for i32 {
    fn parse_duration_like(&self) -> i64 {
        i64::from(*self).max(0)
    }
}

impl DurationLike for u32 {
    fn parse_duration_like(&self) -> i64 {
        i64::from(*self)
    }
}

impl DurationLike for usize {
    fn parse_duration_like(&self) -> i64 {
        i64::try_from(*self).unwrap_or(i64::MAX)
    }
}

impl DurationLike for f64 {
    fn parse_duration_like(&self) -> i64 {
        if self.is_finite() {
            (*self as i64).max(0)
        } else {
            0
        }
    }
}

impl DurationLike for Value {
    fn parse_duration_like(&self) -> i64 {
        match self {
            Value::Null | Value::Bool(_) => 0,
            Value::Number(number) => {
                if let Some(int) = number.as_i64() {
                    int.max(0)
                } else if let Some(float) = number.as_f64() {
                    if float.is_finite() {
                        (float as i64).max(0)
                    } else {
                        0
                    }
                } else {
                    0
                }
            }
            Value::String(text) => parse_duration_text(text),
            _ => 0,
        }
    }
}

impl DurationLike for &Value {
    fn parse_duration_like(&self) -> i64 {
        (*self).parse_duration_like()
    }
}

impl<T: DurationLike> DurationLike for Option<T> {
    fn parse_duration_like(&self) -> i64 {
        self.as_ref()
            .map(DurationLike::parse_duration_like)
            .unwrap_or(0)
    }
}

impl DurationLike for &dyn DurationLike {
    fn parse_duration_like(&self) -> i64 {
        (*self).parse_duration_like()
    }
}

pub fn parse_duration_seconds<T: DurationLike + ?Sized>(raw: &T) -> i64 {
    raw.parse_duration_like()
}

/// Detect PornHub HTTP 200 pages whose video is disabled/removed/private/geo-blocked.
pub fn detect_pornhub_unavailable_reason(
    html: &str,
    vdata: Option<&Map<String, Value>>,
) -> Option<(String, bool)> {
    if let Some(vdata) = vdata {
        if vdata.get("video_unavailable_country") == Some(&Value::Bool(true)) {
            return Some(("当前地区不可用 (地区限制)".to_owned(), false));
        }
        if vdata.get("video_unavailable") == Some(&Value::Bool(true)) {
            return Some(("视频已下架或不可用".to_owned(), true));
        }
    }
    if html.is_empty() {
        return None;
    }
    for captures in PH_NOTICE_BLOCK_RE.captures_iter(html) {
        let inner = captures.get(1).map(|m| m.as_str()).unwrap_or("");
        let stripped = HTML_TAG_STRIP_RE.replace_all(inner, " ");
        let unescaped = html_escape::decode_html_entities(&stripped);
        let notice = collapse_whitespace(&unescaped).to_lowercase();
        if notice.is_empty() {
            continue;
        }
        if notice.contains("disabled") {
            return Some(("视频已被禁用/下架".to_owned(), true));
        }
        if [
            "has been removed",
            "been removed",
            "has been deleted",
            "removed at the request",
            "video removed",
        ]
        .iter()
        .any(|token| notice.contains(token))
        {
            return Some(("视频已下架/删除".to_owned(), true));
        }
        if [
            "flagged for verification",
            "pending review",
            "pending verification",
        ]
        .iter()
        .any(|token| notice.contains(token))
        {
            return Some(("视频审核中，暂不可用".to_owned(), true));
        }
        if notice.contains("private") {
            return Some(("私密视频，无权访问".to_owned(), true));
        }
        if [
            "not available in your country",
            "unavailable in your country",
            "geo-blocked",
            "geoblocked",
        ]
        .iter()
        .any(|token| notice.contains(token))
        {
            return Some(("当前地区不可用 (地区限制)".to_owned(), false));
        }
        if notice.contains("unavailable") {
            return Some(("视频不可用/已下架".to_owned(), true));
        }
    }
    if let Some(title_match) = PH_TITLE_TAG_RE.captures(html) {
        let raw_title = title_match.get(1).map(|m| m.as_str()).unwrap_or("");
        let unescaped = html_escape::decode_html_entities(raw_title);
        let page_title = collapse_whitespace(&unescaped).to_lowercase();
        if page_title.starts_with("video disabled") {
            return Some(("视频已被禁用/下架".to_owned(), true));
        }
        if page_title.starts_with("video removed") {
            return Some(("视频已下架/删除".to_owned(), true));
        }
        if page_title.starts_with("video unavailable") {
            return Some(("视频不可用/已下架".to_owned(), true));
        }
    }
    None
}

pub fn extract_detail_published_and_duration(
    html: &str,
    video_data: Option<&Map<String, Value>>,
) -> (String, i64) {
    let mut published_at = String::new();
    let mut duration_seconds: i64 = 0;
    let mut thumb_candidate = String::new();

    if !html.is_empty() {
        for captures in JSONLD_SCRIPT_RE.captures_iter(html) {
            let body = captures.get(1).map(|m| m.as_str()).unwrap_or("").trim();
            if body.is_empty() {
                continue;
            }
            let Ok(parsed) = serde_json::from_str::<Value>(body) else {
                continue;
            };
            let nodes: Vec<&Value> = match &parsed {
                Value::Array(items) => items.iter().collect(),
                other => vec![other],
            };
            for node in nodes {
                let Some(node_map) = node.as_object() else {
                    continue;
                };
                if published_at.is_empty() {
                    let date_value = node_map
                        .get("uploadDate")
                        .filter(|value| value_is_truthy(Some(value)))
                        .or_else(|| node_map.get("datePublished"));
                    let date_text = truthy_value_string(date_value);
                    published_at = normalize_published_date(Some(date_text.trim()));
                }
                if duration_seconds <= 0
                    && let Some(duration) = node_map.get("duration")
                {
                    duration_seconds = parse_duration_seconds(duration);
                }
                if thumb_candidate.is_empty()
                    && let Some(Value::String(thumb)) = node_map.get("thumbnailUrl")
                {
                    thumb_candidate = thumb.clone();
                }
            }
            if !published_at.is_empty() && duration_seconds > 0 {
                break;
            }
        }
        if published_at.is_empty()
            && let Some(captures) = SUBMITTED_DATE_RE.captures(html)
        {
            published_at = normalize_published_date(captures.get(1).map(|m| m.as_str()));
        }
    }
    if let Some(video_data) = video_data {
        if duration_seconds <= 0 {
            let raw_duration = video_data
                .get("video_duration")
                .filter(|value| value_is_truthy(Some(value)))
                .or_else(|| video_data.get("duration"));
            if let Some(raw_duration) = raw_duration {
                duration_seconds = parse_duration_seconds(raw_duration);
            }
        }
        if published_at.is_empty() {
            let image = video_data
                .get("image_url")
                .filter(|value| value_is_truthy(Some(value)))
                .or_else(|| video_data.get("poster"));
            let image_text = truthy_value_string(image);
            published_at = extract_date_from_cdn_url(Some(image_text.trim()));
        }
    }
    if published_at.is_empty() && !thumb_candidate.is_empty() {
        published_at = extract_date_from_cdn_url(Some(&thumb_candidate));
    }
    (published_at, duration_seconds)
}

pub fn extract_viewkey_from_url(url: Option<&str>) -> Option<String> {
    let raw = url?;
    if raw.is_empty() {
        return None;
    }
    if is_xhamster_url(Some(raw)) {
        return extract_xhamster_viewkey(Some(raw));
    }
    VIEWKEY_RE
        .captures(raw)
        .map(|captures| captures[1].to_owned())
}

pub fn build_video_page_url(site: &str, viewkey: &str) -> String {
    if site == "xhamster" {
        return build_xhamster_video_page_url(viewkey);
    }
    format!(
        "https://www.pornhub.com/view_video.php?{}",
        crate::parsers::util::urlencode([("viewkey".to_owned(), viewkey.to_owned())])
    )
}

pub fn safe_video_page_url(raw_url: Option<&str>, site: &str, viewkey: &str) -> String {
    let url = raw_url.unwrap_or("").trim();
    if is_site_url(url, site, false)
        && extract_viewkey_from_url(Some(url)).as_deref() == Some(viewkey)
    {
        return url.to_owned();
    }
    build_video_page_url(site, viewkey)
}

fn video_url_key(url: &str) -> Option<String> {
    let trimmed = url.trim();
    if is_xhamster_url(Some(trimmed)) {
        return extract_xhamster_viewkey(Some(trimmed));
    }
    if !is_site_url(trimmed, "pornhub", true) {
        return None;
    }
    extract_viewkey_from_url(Some(trimmed))
}

pub fn is_video_url(url: &str) -> bool {
    video_url_key(url).is_some()
}

/// Keep the first submitted link for each supported video identifier.
pub fn collect_video_urls<I, S>(values: I) -> (Vec<String>, usize)
where
    I: IntoIterator<Item = S>,
    S: AsRef<str>,
{
    let mut videos: BTreeMap<(String, String), String> = BTreeMap::new();
    let mut order: Vec<(String, String)> = Vec::new();
    let mut ignored = 0usize;
    for value in values {
        let raw = value.as_ref();
        let url = raw.trim();
        if url.is_empty() || url.starts_with('#') {
            continue;
        }
        let Some(key) = video_url_key(url) else {
            ignored += 1;
            continue;
        };
        let site = if is_xhamster_url(Some(url)) {
            "xhamster"
        } else {
            "pornhub"
        };
        let map_key = (site.to_owned(), key);
        if let std::collections::btree_map::Entry::Vacant(entry) = videos.entry(map_key.clone()) {
            order.push(map_key);
            entry.insert(url.to_owned());
        }
    }
    let urls = order
        .into_iter()
        .filter_map(|key| videos.remove(&key))
        .collect();
    (urls, ignored)
}

pub fn extract_balanced_segment(
    text: &str,
    start_idx: usize,
    open_ch: char,
    close_ch: char,
) -> Option<String> {
    if start_idx >= text.len() || !text.is_char_boundary(start_idx) {
        return None;
    }
    if !text[start_idx..].starts_with(open_ch) {
        return None;
    }
    let mut depth = 0i64;
    let mut quote: Option<char> = None;
    let mut escaped = false;
    for (offset, ch) in text[start_idx..].char_indices() {
        if let Some(quote_ch) = quote {
            if escaped {
                escaped = false;
            } else if ch == '\\' {
                escaped = true;
            } else if ch == quote_ch {
                quote = None;
            }
            continue;
        }
        if ch == '"' || ch == '\'' {
            quote = Some(ch);
            continue;
        }
        if ch == open_ch {
            depth += 1;
        } else if ch == close_ch {
            depth -= 1;
            if depth == 0 {
                let end = start_idx + offset + ch.len_utf8();
                return Some(text[start_idx..end].to_owned());
            }
        }
    }
    None
}

fn extract_shorties_data(
    html: &str,
    current_url: &str,
    viewkey: Option<&str>,
) -> Option<Map<String, Value>> {
    if !current_url.contains("/shorties/") && !html.contains("JSON_SHORTIES") {
        return None;
    }
    let marker = "JSON_SHORTIES = insertAfterNthPosition(";
    let pos = html.find(marker)?;
    let arr_start = html[pos..].find('[')? + pos;
    let arr_str = extract_balanced_segment(html, arr_start, '[', ']')?;
    let parsed: Value = serde_json::from_str(&arr_str).ok()?;
    let Value::Array(items) = parsed else {
        return None;
    };
    let norm_url = current_url
        .split('?')
        .next()
        .unwrap_or("")
        .trim_end_matches('/')
        .to_owned();
    for item in items {
        let Some(item_map) = item.as_object() else {
            continue;
        };
        let ivk = truthy_value_string(item_map.get("vkey")).trim().to_owned();
        let s_url = truthy_value_string(item_map.get("shortieUrl"))
            .split('?')
            .next()
            .unwrap_or("")
            .trim_end_matches('/')
            .to_owned();
        let u_url = truthy_value_string(item_map.get("uniqueUrl"))
            .split('?')
            .next()
            .unwrap_or("")
            .trim_end_matches('/')
            .to_owned();
        let l_url = truthy_value_string(item_map.get("linkUrl"));
        let viewkey_matched = viewkey.is_some_and(|viewkey| {
            !viewkey.is_empty()
                && (ivk == viewkey
                    || s_url.contains(viewkey)
                    || u_url.contains(viewkey)
                    || l_url.contains(viewkey))
        });
        let url_matched = !norm_url.is_empty() && (norm_url == s_url || norm_url == u_url);
        let matched = viewkey_matched || url_matched;
        let has_media = item_map
            .get("mediaDefinitions")
            .and_then(Value::as_array)
            .is_some_and(|defs| !defs.is_empty());
        if matched && has_media {
            let mut data = item_map.clone();
            if !data.contains_key("video_title")
                && let Some(title) = item_map.get("videoTitle")
                && value_is_truthy(Some(title))
            {
                data.insert("video_title".to_owned(), title.clone());
            }
            return Some(data);
        }
    }
    None
}

pub fn extract_flashvars(
    html: &str,
    current_url: &str,
    viewkey: Option<&str>,
) -> Option<Map<String, Value>> {
    if current_url.contains("/shorties/")
        && let Some(shortie) = extract_shorties_data(html, current_url, viewkey)
    {
        return Some(shortie);
    }
    if let Some(start_match) = FLASHVARS_START_RE.find(html) {
        let brace_start = start_match.end() - 1;
        if let Some(json_str) = extract_balanced_segment(html, brace_start, '{', '}')
            && let Ok(Value::Object(parsed)) = serde_json::from_str::<Value>(&json_str)
            && parsed.contains_key("mediaDefinitions")
        {
            return Some(parsed);
        }
    }
    let document = parse_document(html);
    let tree = document.root_element();
    if let Some(script_selector) = parse_selector("script") {
        for script in tree.select(&script_selector) {
            if script
                .value()
                .attr("src")
                .is_some_and(|src| !src.trim().is_empty())
            {
                continue;
            }
            let txt = element_text(script);
            if !txt.contains("mediaDefinitions") {
                continue;
            }
            for captures in GENERIC_VAR_RE.captures_iter(&txt) {
                let body = captures.get(1).map(|m| m.as_str()).unwrap_or("");
                if let Ok(Value::Object(parsed)) = serde_json::from_str::<Value>(body)
                    && parsed.get("mediaDefinitions").is_some_and(Value::is_array)
                {
                    return Some(parsed);
                }
            }
        }
    }
    extract_shorties_data(html, current_url, viewkey)
}

fn extract_title(
    tree: Option<ElementRef<'_>>,
    js_title: Option<&str>,
    viewkey: &str,
    url: &str,
    selectors: &SelectorSettings,
) -> String {
    let mut title = String::new();
    if let Some(tree) = tree {
        let h1_selectors = selectors.split_list("detail_page_h1_titles");
        if let Some(h1) = select_one(tree, &h1_selectors) {
            title = element_text(h1).trim().to_owned();
        }
        if title.is_empty()
            && !selectors.detail_page_og_title_meta.is_empty()
            && let Some(og) = select_one(
                tree,
                std::slice::from_ref(&selectors.detail_page_og_title_meta),
            )
        {
            title = og.attr("content").unwrap_or("").trim().to_owned();
        }
        if (title.is_empty() || title.to_lowercase() == "pornhub.com")
            && !selectors.detail_page_title_tag.is_empty()
            && let Some(tag) =
                select_one(tree, std::slice::from_ref(&selectors.detail_page_title_tag))
        {
            let mut raw = element_text(tag).trim().to_owned();
            let suffix = " - pornhub.com";
            if raw.to_lowercase().ends_with(suffix) {
                raw.truncate(raw.len() - suffix.len());
                raw = raw.trim().to_owned();
            }
            title = raw;
        }
    }
    if title.is_empty()
        && let Some(js_title) = js_title
    {
        title = js_title.trim().to_owned();
    }
    if title.is_empty() {
        let fallback = if viewkey.is_empty() {
            basename(url)
        } else {
            viewkey.to_owned()
        };
        title = format!("未知标题_{fallback}");
    }
    title
}

fn uploader_from_profile_url(profile_url: &str) -> Option<(String, String)> {
    let parts = raw_path_parts(profile_url);
    if parts.len() >= 2 {
        let utype = parts[0].to_lowercase();
        if matches!(utype.as_str(), "model" | "pornstar" | "user" | "users") {
            return Some((
                parts[1].clone(),
                if matches!(utype.as_str(), "user" | "users") {
                    "users".to_owned()
                } else {
                    utype
                },
            ));
        }
    }
    None
}

fn extract_uploader_from_video_data(video_data: Option<&Map<String, Value>>) -> (String, String) {
    let Some(video_data) = video_data else {
        return (String::new(), "model".to_owned());
    };
    let profile_url = truthy_value_string(video_data.get("profileUrl"))
        .trim()
        .to_owned();
    match uploader_from_profile_url(&profile_url) {
        Some((name, target_type)) => (name, target_type),
        None => (String::new(), "model".to_owned()),
    }
}

fn extract_uploader(
    tree: Option<ElementRef<'_>>,
    video_data: Option<&Map<String, Value>>,
    selectors: &SelectorSettings,
) -> (String, String) {
    if let Some(tree) = tree {
        let container_selectors = selectors.split_list("detail_page_uploader_container");
        if let Some(container) = select_one(tree, &container_selectors) {
            let link_selectors = selectors.split_list("detail_page_uploader_link_in_container");
            if let Some(link) = select_one(container, &link_selectors) {
                let href = link.attr("href").unwrap_or("").trim();
                if let Some(found) = uploader_from_profile_url(href) {
                    return found;
                }
            }
        }
    }
    extract_uploader_from_video_data(video_data)
}

fn extract_uploader_profile(
    tree: Option<ElementRef<'_>>,
    video_data: Option<&Map<String, Value>>,
    selectors: &SelectorSettings,
    base_url: &str,
) -> (String, String) {
    let mut display_name = String::new();
    let mut avatar_url = String::new();
    if let Some(tree) = tree {
        let container_selectors = selectors.split_list("detail_page_uploader_container");
        if let Some(container) = select_one(tree, &container_selectors) {
            let link_selectors = selectors.split_list("detail_page_uploader_link_in_container");
            if let Some(link) = select_one(container, &link_selectors) {
                let text = collapse_whitespace(&element_text(link));
                let lower = text.to_lowercase();
                if !text.is_empty() && !matches!(lower.as_str(), "pornhub" | "avatar" | "profile") {
                    display_name = html_escape::decode_html_entities(&text).into_owned();
                }
            }
            if let Some(img_selector) = parse_selector("img") {
                for img in container.select(&img_selector) {
                    let src = img
                        .value()
                        .attr("src")
                        .filter(|value| !value.trim().is_empty())
                        .or_else(|| img.value().attr("data-src"))
                        .unwrap_or("")
                        .trim()
                        .to_owned();
                    if src.is_empty() || src.starts_with("data:") {
                        continue;
                    }
                    let resolved = urljoin(base_url, &src);
                    if resolved.contains("/pics/users/default/") {
                        continue;
                    }
                    avatar_url = resolved;
                    if display_name.is_empty() {
                        let alt = img.value().attr("alt").unwrap_or("").trim();
                        let lower_alt = alt.to_lowercase();
                        if !alt.is_empty()
                            && !matches!(
                                lower_alt.as_str(),
                                "pornhub" | "avatar" | "profile" | "user avatar"
                            )
                        {
                            display_name = html_escape::decode_html_entities(alt).into_owned();
                        }
                    }
                    break;
                }
            }
        }
    }
    if display_name.is_empty()
        && let Some(video_data) = video_data
    {
        for key in ["author", "uploader"] {
            let value = truthy_value_string(video_data.get(key)).trim().to_owned();
            if !value.is_empty() {
                display_name = html_escape::decode_html_entities(&value).into_owned();
                break;
            }
        }
    }
    (display_name, avatar_url)
}

pub fn is_mp4_media_option(option: &Map<String, Value>) -> bool {
    let video_url = match option.get("videoUrl") {
        Some(Value::String(text)) if !text.trim().is_empty() => text.trim(),
        _ => return false,
    };
    let path = if let Ok(parsed) = url::Url::parse(video_url) {
        parsed.path().to_lowercase()
    } else {
        // Mirror `urllib.parse.urlparse(video_url).path` for relative and
        // protocol-relative media URLs (e.g. `//ev.phncdn.com/720.mp4`).
        let before = video_url.split(['?', '#']).next().unwrap_or("");
        if let Some(rest) = before.strip_prefix("//") {
            rest.find('/')
                .map(|index| rest[index..].to_lowercase())
                .unwrap_or_default()
        } else {
            before.to_lowercase()
        }
    };
    if path.ends_with(".m3u8") || path.ends_with(".webm") {
        return false;
    }
    let format = truthy_value_string(option.get("format"))
        .trim()
        .to_lowercase();
    if !format.is_empty() {
        return format == "mp4" || format == "video/mp4";
    }
    path.ends_with(".mp4")
}

pub fn media_height(option: &Map<String, Value>) -> i64 {
    let quality = truthy_value_string(option.get("quality"));
    // Mirror Python's `\d{1,4}(?!\d)` behavior (no lookaround in regex crate).
    let bytes = quality.as_bytes();
    for start in 0..bytes.len() {
        if !bytes[start].is_ascii_digit() {
            continue;
        }
        let mut run_end = start;
        while run_end < bytes.len() && bytes[run_end].is_ascii_digit() {
            run_end += 1;
        }
        let run_len = run_end - start;
        if run_len <= 4 {
            return quality[start..run_end].parse::<i64>().unwrap_or(0);
        }
        // Try the longest suffix of this digit run that has <= 4 digits and is
        // not followed by another digit (matches regex engine scanning).
        let candidate_start = run_end - 4;
        if candidate_start >= start {
            return quality[candidate_start..run_end]
                .parse::<i64>()
                .unwrap_or(0);
        }
    }
    0
}

fn mp4_option_list(values: Option<&Value>, base_url: &str) -> Vec<Map<String, Value>> {
    let mut options = Vec::new();
    let Some(Value::Array(items)) = values else {
        return options;
    };
    for value in items {
        let Some(map) = value.as_object() else {
            continue;
        };
        if !is_mp4_media_option(map) {
            continue;
        }
        let raw_url = match map.get("videoUrl") {
            Some(Value::String(text)) => text.trim(),
            _ => continue,
        };
        let joined = urljoin(base_url, raw_url);
        if url::Url::parse(&joined).is_err() {
            continue;
        }
        let mut option = map.clone();
        option.insert("videoUrl".to_owned(), Value::String(joined));
        options.push(option);
    }
    options
}

fn describe_media_sources(options: &[Map<String, Value>]) -> Vec<MediaSource> {
    let mut sorted: Vec<&Map<String, Value>> = options.iter().collect();
    sorted.sort_by_key(|option| std::cmp::Reverse(media_height(option)));
    sorted
        .into_iter()
        .map(|option| {
            let height = media_height(option);
            let url = option
                .get("videoUrl")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_owned();
            MediaSource::new(
                url,
                if height > 0 {
                    format!("{height}p")
                } else {
                    String::new()
                },
            )
        })
        .collect()
}

pub fn select_best_mp4_option(
    options: &[Map<String, Value>],
    preferred_qualities: Option<&BTreeSet<String>>,
) -> (Option<String>, Option<String>, Option<String>) {
    let mut usable: Vec<&Map<String, Value>> = options
        .iter()
        .filter(|option| is_mp4_media_option(option))
        .collect();
    if usable.is_empty() {
        return (None, None, Some("无可用 MP4 选项".to_owned()));
    }
    if let Some(preferred) = preferred_qualities
        && !preferred.is_empty()
    {
        let filtered: Vec<&Map<String, Value>> = usable
            .iter()
            .copied()
            .filter(|option| preferred.contains(&media_height(option).to_string()))
            .collect();
        if filtered.is_empty() {
            let mut sorted: Vec<&String> = preferred.iter().collect();
            sorted.sort_by(|a, b| {
                let ah = a.parse::<i64>().unwrap_or(0);
                let bh = b.parse::<i64>().unwrap_or(0);
                bh.cmp(&ah)
            });
            let q_str = sorted
                .iter()
                .map(|s| s.as_str())
                .collect::<Vec<_>>()
                .join(",");
            return (None, None, Some(format!("无偏好画质 ({q_str}p)")));
        }
        usable = filtered;
    }
    let mut best = usable[0];
    let mut best_height = media_height(best);
    for option in usable.iter().skip(1) {
        let height = media_height(option);
        if height > best_height {
            best = option;
            best_height = height;
        }
    }
    let quality = best
        .get("quality")
        .map(|value| truthy_value_string(Some(value)))
        .unwrap_or_else(|| "0".to_owned());
    let quality = if !quality.is_empty() && quality.bytes().all(|b| b.is_ascii_digit()) {
        format!("{quality}p")
    } else {
        quality
    };
    let video_url = best
        .get("videoUrl")
        .and_then(Value::as_str)
        .map(str::to_owned);
    if video_url.is_none() {
        return (None, None, Some("无可用 MP4 选项".to_owned()));
    }
    (video_url, Some(quality), None)
}

pub fn matches_keywords(
    title: &str,
    include_kw: Option<&BTreeSet<String>>,
    exclude_kw: Option<&BTreeSet<String>>,
) -> Option<String> {
    let lower = title.to_lowercase();
    if let Some(include) = include_kw
        && !include.is_empty()
        && !include.iter().any(|keyword| lower.contains(keyword))
    {
        return Some("不含指定关键词".to_owned());
    }
    if let Some(exclude) = exclude_kw
        && !exclude.is_empty()
        && exclude.iter().any(|keyword| lower.contains(keyword))
    {
        return Some("命中排除关键词".to_owned());
    }
    None
}

#[derive(Debug, Clone)]
struct ParsedVideoHtmlFields {
    vdata: Option<Map<String, Value>>,
    title: String,
    uploader_name: String,
    uploader_type: String,
    uploader_display_name: String,
    uploader_avatar_url: String,
    published_at: String,
    duration_seconds: i64,
    subscribe_action: Option<SubscribeAction>,
}

fn parse_video_html_fields(
    html: &str,
    final_url: &str,
    vkey: &str,
    selectors: &SelectorSettings,
    uploader_hint: Option<&(String, String)>,
    skip_dom: bool,
) -> ParsedVideoHtmlFields {
    let vdata = extract_flashvars(
        html,
        final_url,
        if vkey.is_empty() { None } else { Some(vkey) },
    );
    let (published_at, duration_seconds) =
        extract_detail_published_and_duration(html, vdata.as_ref());
    let subscribe_action = extract_subscribe_action(html);
    let js_title = vdata
        .as_ref()
        .and_then(|map| map.get("video_title"))
        .filter(|value| value_is_truthy(Some(value)))
        .map(|value| truthy_value_string(Some(value)));
    let mut title = js_title
        .as_deref()
        .map(|value| html_escape::decode_html_entities(value.trim()).into_owned())
        .unwrap_or_default();
    let (mut uploader_name, mut uploader_type) = match uploader_hint {
        Some((name, target_type)) if !name.is_empty() => (name.clone(), target_type.clone()),
        _ => extract_uploader_from_video_data(vdata.as_ref()),
    };
    let document = if !skip_dom && (title.is_empty() || uploader_name.is_empty()) {
        Some(parse_document(html))
    } else {
        None
    };
    let tree = document.as_ref().map(|doc| doc.root_element());
    if let Some(tree) = tree {
        if title.is_empty() {
            title = extract_title(Some(tree), js_title.as_deref(), vkey, final_url, selectors);
        }
        if uploader_name.is_empty() {
            let (name, target_type) = extract_uploader(Some(tree), vdata.as_ref(), selectors);
            uploader_name = name;
            uploader_type = target_type;
        }
    }
    let (uploader_display_name, uploader_avatar_url) =
        extract_uploader_profile(tree, vdata.as_ref(), selectors, final_url);
    if title.is_empty() {
        let fallback = if vkey.is_empty() {
            basename(final_url)
        } else {
            vkey.to_owned()
        };
        title = format!("未知标题_{fallback}");
    }
    ParsedVideoHtmlFields {
        vdata,
        title,
        uploader_name,
        uploader_type,
        uploader_display_name,
        uploader_avatar_url,
        published_at,
        duration_seconds,
        subscribe_action,
    }
}

async fn fetch_page_html(
    ctx: &TaskHttpContext,
    page_url: &str,
    vkey: &str,
    timeout: Duration,
) -> (Option<String>, String, Option<String>) {
    let options = FetchOptions::get().timeout(timeout).log_label(format!(
        "详情页 {}",
        if vkey.is_empty() { page_url } else { vkey }
    ));
    match ctx.fetch_with_pow(page_url, options).await {
        Err(err) => (None, page_url.to_owned(), Some(err.message())),
        Ok(response) => {
            if response.status_code == 404 {
                return (
                    None,
                    response.final_url,
                    Some("404 无效/已删除视频".to_owned()),
                );
            }
            if response.status_code >= 400 {
                return (
                    None,
                    response.final_url,
                    Some(format!("详情页返回 HTTP {}", response.status_code)),
                );
            }
            (Some(response.text), response.final_url, None)
        }
    }
}

pub async fn fetch_single_video_detail(
    ctx: &TaskHttpContext,
    page_url: &str,
    selectors: &SelectorSettings,
    options: &DetailFetchOptions,
) -> VideoDetail {
    if is_xhamster_url(Some(page_url)) {
        return crate::parsers::xhamster::video::fetch_xhamster_video_detail(
            ctx, page_url, options,
        )
        .await;
    }
    let vkey = extract_viewkey_from_url(Some(page_url)).unwrap_or_default();
    let page_timeout = Duration::from_secs_f64(options.timeout.unwrap_or(15.0).max(5.0));
    let media_timeout = Duration::from_secs_f64(options.timeout.unwrap_or(12.0).max(5.0));

    let (mut html, mut final_url, err) = fetch_page_html(ctx, page_url, &vkey, page_timeout).await;
    let Some(mut html_text) = html.take() else {
        return VideoDetail {
            viewkey: vkey.clone(),
            title: format!("解析失败_{vkey}"),
            page_url: page_url.to_owned(),
            referer_url: final_url,
            page_num: options.page_num,
            item_num: options.item_num,
            error: Some(err.unwrap_or_else(|| "页面为空".to_owned())),
            ..VideoDetail::default()
        };
    };

    let mut retried_reload = false;
    loop {
        if ctx.is_cancelled() {
            return VideoDetail {
                viewkey: vkey,
                page_url: page_url.to_owned(),
                referer_url: final_url,
                page_num: options.page_num,
                item_num: options.item_num,
                error: Some("操作已取消".to_owned()),
                ..VideoDetail::default()
            };
        }
        let fields = parse_video_html_fields(
            &html_text,
            &final_url,
            &vkey,
            selectors,
            options.uploader_hint.as_ref(),
            options.skip_dom,
        );
        if let Some(reason) = matches_keywords(
            &fields.title,
            options.include_keywords.as_ref(),
            options.exclude_keywords.as_ref(),
        ) {
            return VideoDetail {
                viewkey: vkey,
                title: fields.title,
                page_url: page_url.to_owned(),
                referer_url: final_url,
                uploader_username: fields.uploader_name,
                uploader_type: fields.uploader_type,
                uploader_display_name: fields.uploader_display_name,
                uploader_avatar_url: fields.uploader_avatar_url,
                page_num: options.page_num,
                item_num: options.item_num,
                error: Some(reason),
                filtered_out: true,
                published_at: fields.published_at,
                duration_seconds: fields.duration_seconds,
                subscribe_action: fields.subscribe_action,
                ..VideoDetail::default()
            };
        }

        let mut remote_url: Option<String> = None;
        let mut mp4_options: Vec<Map<String, Value>> = Vec::new();
        if let Some(Value::Array(media_defs)) = fields
            .vdata
            .as_ref()
            .and_then(|map| map.get("mediaDefinitions"))
        {
            for item in media_defs {
                let Some(item_map) = item.as_object() else {
                    continue;
                };
                if item_map.get("remote") == Some(&Value::Bool(true)) {
                    let candidate = item_map
                        .get("videoUrl")
                        .and_then(Value::as_str)
                        .map(str::trim)
                        .unwrap_or("");
                    if remote_url.is_none() && !candidate.is_empty() {
                        let joined = urljoin(&final_url, candidate);
                        if url::Url::parse(&joined).is_ok() {
                            remote_url = Some(joined);
                        }
                    }
                } else if is_mp4_media_option(item_map) {
                    mp4_options.extend(mp4_option_list(
                        Some(&Value::Array(vec![item.clone()])),
                        &final_url,
                    ));
                }
            }
        }

        let vdata_unavailable = fields.vdata.as_ref().is_some_and(|vdata| {
            vdata.get("video_unavailable") == Some(&Value::Bool(true))
                || vdata.get("video_unavailable_country") == Some(&Value::Bool(true))
        });
        let mut unavailable_info: Option<(String, bool)> = None;
        if mp4_options.is_empty() && (remote_url.is_none() || vdata_unavailable) {
            unavailable_info = detect_pornhub_unavailable_reason(&html_text, fields.vdata.as_ref());
        }

        let mut media_lookup_failed = false;
        if let Some(remote) = remote_url.clone() {
            let gm_base = if ctx.retry_delay_base() >= 0.0 {
                ctx.retry_delay_base().min(1.0)
            } else {
                1.0
            };
            let gm_cap = if ctx.retry_delay_max() >= 0.0 {
                ctx.retry_delay_max().min(6.0).max(gm_base)
            } else {
                6.0
            };
            let gm_options = FetchOptions::get()
                .timeout(media_timeout)
                .max_retries(5)
                .retry_delay_base(gm_base)
                .retry_delay_max(gm_cap)
                .log_label(format!("get_media {vkey}"));
            match ctx.fetch_with_pow(&remote, gm_options).await {
                Err(err) if err.is_cancelled() => {
                    return VideoDetail {
                        viewkey: vkey,
                        title: fields.title,
                        page_url: page_url.to_owned(),
                        referer_url: final_url,
                        page_num: options.page_num,
                        item_num: options.item_num,
                        error: Some("操作已取消".to_owned()),
                        ..VideoDetail::default()
                    };
                }
                Err(_) => media_lookup_failed = true,
                Ok(gm_res) => {
                    if gm_res.status_code < 400 {
                        match serde_json::from_str::<Value>(&gm_res.text) {
                            Ok(Value::Array(items)) => {
                                mp4_options.extend(mp4_option_list(
                                    Some(&Value::Array(items)),
                                    &gm_res.final_url,
                                ));
                            }
                            Ok(_) | Err(_) => media_lookup_failed = true,
                        }
                    } else {
                        media_lookup_failed = true;
                    }
                }
            }
        }

        if mp4_options.is_empty() {
            if let Some((reason, permanent_skip)) = unavailable_info {
                return VideoDetail {
                    viewkey: vkey,
                    title: fields.title,
                    page_url: page_url.to_owned(),
                    referer_url: final_url,
                    uploader_username: fields.uploader_name,
                    uploader_type: fields.uploader_type,
                    uploader_display_name: fields.uploader_display_name,
                    uploader_avatar_url: fields.uploader_avatar_url,
                    page_num: options.page_num,
                    item_num: options.item_num,
                    error: Some(reason),
                    filtered_out: permanent_skip,
                    published_at: fields.published_at,
                    duration_seconds: fields.duration_seconds,
                    subscribe_action: fields.subscribe_action,
                    ..VideoDetail::default()
                };
            }
            if !retried_reload && !ctx.is_cancelled() {
                retried_reload = true;
                let (new_html, new_final, reload_err) =
                    fetch_page_html(ctx, page_url, &vkey, page_timeout).await;
                final_url = new_final;
                let Some(new_html) = new_html else {
                    return VideoDetail {
                        viewkey: vkey,
                        title: fields.title,
                        page_url: page_url.to_owned(),
                        referer_url: final_url,
                        uploader_username: fields.uploader_name,
                        uploader_type: fields.uploader_type,
                        page_num: options.page_num,
                        item_num: options.item_num,
                        error: Some(reload_err.unwrap_or_else(|| "无可用 MP4 源".to_owned())),
                        published_at: fields.published_at,
                        duration_seconds: fields.duration_seconds,
                        ..VideoDetail::default()
                    };
                };
                html_text = new_html;
                continue;
            }
            return VideoDetail {
                viewkey: vkey,
                title: fields.title,
                page_url: page_url.to_owned(),
                referer_url: final_url,
                uploader_username: fields.uploader_name,
                uploader_type: fields.uploader_type,
                page_num: options.page_num,
                item_num: options.item_num,
                error: Some(if media_lookup_failed {
                    "媒体接口获取失败".to_owned()
                } else {
                    "无可用 MP4 媒体源".to_owned()
                }),
                published_at: fields.published_at,
                duration_seconds: fields.duration_seconds,
                subscribe_action: fields.subscribe_action,
                ..VideoDetail::default()
            };
        }

        let (download_url, quality, sel_err) =
            select_best_mp4_option(&mp4_options, options.preferred_qualities.as_ref());
        if sel_err.is_some() || download_url.is_none() {
            return VideoDetail {
                viewkey: vkey,
                title: fields.title,
                page_url: page_url.to_owned(),
                referer_url: final_url,
                uploader_username: fields.uploader_name,
                uploader_type: fields.uploader_type,
                page_num: options.page_num,
                item_num: options.item_num,
                error: Some(if media_lookup_failed {
                    "媒体接口获取失败，无法确认全部可用画质".to_owned()
                } else {
                    sel_err.unwrap_or_else(|| "筛选后无可用链接".to_owned())
                }),
                filtered_out: options.preferred_qualities.is_some() && !media_lookup_failed,
                published_at: fields.published_at,
                duration_seconds: fields.duration_seconds,
                subscribe_action: fields.subscribe_action,
                ..VideoDetail::default()
            };
        }
        return VideoDetail {
            viewkey: vkey,
            title: fields.title,
            page_url: page_url.to_owned(),
            referer_url: final_url,
            download_url,
            quality: quality.unwrap_or_default(),
            video_format: "mp4".to_owned(),
            uploader_username: fields.uploader_name,
            uploader_type: fields.uploader_type,
            uploader_display_name: fields.uploader_display_name,
            uploader_avatar_url: fields.uploader_avatar_url,
            page_num: options.page_num,
            item_num: options.item_num,
            mp4_sources: if options.include_mp4_sources {
                describe_media_sources(&mp4_options)
            } else {
                Vec::new()
            },
            published_at: fields.published_at,
            duration_seconds: fields.duration_seconds,
            subscribe_action: fields.subscribe_action,
            ..VideoDetail::default()
        };
    }
}

/// Alias requested by callers that use the shorter name.
pub async fn fetch_video_detail(
    ctx: &TaskHttpContext,
    page_url: &str,
    selectors: &SelectorSettings,
    options: &DetailFetchOptions,
) -> VideoDetail {
    fetch_single_video_detail(ctx, page_url, selectors, options).await
}

pub async fn fetch_video_details_batch(
    ctx: &TaskHttpContext,
    items: &[(String, i64, i64)],
    selectors: &SelectorSettings,
    options: &DetailFetchOptions,
    concurrency: usize,
) -> Vec<VideoDetail> {
    use futures_util::StreamExt;
    if items.is_empty() {
        return Vec::new();
    }
    let total = items.len();
    let concurrency = concurrency.max(1).min(total);
    let results: Vec<Option<VideoDetail>> = vec![None; total];
    let results = std::sync::Arc::new(Mutex::new(results));
    {
        let results = results.clone();
        futures_util::stream::iter(items.iter().enumerate())
            .for_each_concurrent(
                concurrency,
                move |(index, (page_url, page_num, item_num))| {
                    let results = results.clone();
                    async move {
                        if ctx.is_cancelled() {
                            let detail = VideoDetail {
                                viewkey: extract_viewkey_from_url(Some(page_url))
                                    .unwrap_or_default(),
                                page_url: page_url.clone(),
                                referer_url: page_url.clone(),
                                error: Some("操作已取消".to_owned()),
                                ..VideoDetail::default()
                            };
                            results.lock().unwrap_or_else(|e| e.into_inner())[index] = Some(detail);
                            return;
                        }
                        let mut item_options = options.clone();
                        item_options.page_num = *page_num;
                        item_options.item_num = *item_num;
                        let detail =
                            fetch_single_video_detail(ctx, page_url, selectors, &item_options)
                                .await;
                        results.lock().unwrap_or_else(|e| e.into_inner())[index] = Some(detail);
                    }
                },
            )
            .await;
    }
    let results = {
        let mut guard = results.lock().unwrap_or_else(|e| e.into_inner());
        std::mem::take(&mut *guard)
    };
    results.into_iter().flatten().collect()
}
