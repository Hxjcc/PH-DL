//! Streaming MP4 downloader with true HTTP Range resume and progress callbacks.
//!
//! Semantic port of `backend/app/services/downloader.py` and
//! `backend/app/services/http_proxy.py::open_media_response`.

use std::collections::{BTreeSet, HashSet, VecDeque};
use std::fs::{File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, LazyLock, Mutex};
use std::time::{Duration, Instant};

use futures_util::StreamExt;
use rand::RngCore;
use regex::Regex;
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};
use thiserror::Error;
use tokio::sync::Semaphore;

use crate::config::SelectorSettings;
use crate::parsers::client::{CancelFlag, TaskHttpContext};
use crate::parsers::pornhub::video::{DetailFetchOptions, fetch_single_video_detail};
use crate::parsers::urls::upstream_host;
use crate::services::filename::{
    is_valid_video_file, is_within_directory, normalized_quality, video_filename_base,
};
use crate::services::media_http::{
    self, DOWNLOAD_HEADERS, MediaHttpError, MediaResponse, build_media_client,
    content_length_header, identity_encoding, media_request_headers,
};
use crate::urlsplit::urlsplit;

const MIB: u64 = 1024 * 1024;
pub const RANGE_BYTES: u64 = 4 * MIB;
pub const RANGE_READ_BYTES: usize = 512 * 1024;
const STREAM_FLUSH_INTERVAL: Duration = Duration::from_millis(250);
const MAX_CHECKPOINT_BYTES: usize = 16_384;
const MAX_CHECKPOINT_RANGES: usize = 128;
const MAX_FILE_BYTES: u64 = (1 << 63) - 1;
const DEFAULT_CHECKPOINT_WRITE_INTERVAL: f64 = 3.0;
const EXPIRED_MEDIA_CODES: [u16; 3] = [403, 410, 472];
const SIGNED_QUERY_KEYS: [&str; 8] = [
    "token",
    "sig",
    "signature",
    "expires",
    "validfrom",
    "validto",
    "hash",
    "hdnea",
];

static VIEWKEY_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"\A[A-Za-z0-9_-]{1,128}\z").expect("viewkey regex must compile"));
static SATISFIED_RANGE_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"\Abytes ([0-9]+)-([0-9]+)/([0-9]+)\z").expect("satisfied range regex")
});
static UNSATISFIED_RANGE_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"\Abytes \*/([0-9]+)\z").expect("unsatisfied range regex"));

pub type ProgressCallback = Arc<dyn Fn(u64, u64, f64) + Send + Sync>;
pub type LogCallback = Arc<dyn Fn(&str, &str) + Send + Sync>;
pub type DiskUsageFn = Arc<dyn Fn(&Path) -> (u64, u64) + Send + Sync>;

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct DownloadOutcome {
    pub success: bool,
    pub cancelled: bool,
    pub local_path: Option<PathBuf>,
    pub temp_path: Option<PathBuf>,
    pub file_size: u64,
    pub quality: String,
    pub download_url: String,
    pub error: String,
    pub disk_wait_bytes: u64,
    pub disk_wait: bool,
    pub retryable: bool,
}

impl DownloadOutcome {
    pub fn failure(error: impl Into<String>) -> Self {
        Self {
            success: false,
            retryable: true,
            error: error.into(),
            ..Self::default()
        }
    }
}

#[derive(Debug, Error, Clone, PartialEq, Eq)]
#[error("{message}")]
pub struct DiskSpaceError {
    pub message: String,
    pub required_bytes: u64,
    pub during_write: bool,
}

impl DiskSpaceError {
    pub fn new(message: impl Into<String>, required_bytes: u64, during_write: bool) -> Self {
        Self {
            message: message.into(),
            required_bytes,
            during_write,
        }
    }
}

struct BudgetInner {
    reserved: Mutex<u64>,
}

/// Byte reservations shared across concurrent downloads plus a write-time disk floor.
#[derive(Clone)]
pub struct DownloadDiskBudget {
    path: PathBuf,
    keep_free_bytes: u64,
    usage_fn: DiskUsageFn,
    inner: Arc<BudgetInner>,
}

struct GuardState {
    remaining: u64,
    last_free: u64,
    written_since_check: u64,
}

struct ReservationCore {
    budget: DownloadDiskBudget,
    active: bool,
    state: Mutex<GuardState>,
}

impl Drop for ReservationCore {
    fn drop(&mut self) {
        if !self.active {
            return;
        }
        let remaining = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .remaining;
        self.budget.release(remaining);
    }
}

#[derive(Clone)]
pub struct DiskReservationGuard {
    core: Arc<ReservationCore>,
}

pub struct DiskWriteTicket {
    budget: Option<DownloadDiskBudget>,
    size: u64,
}

impl Drop for DiskWriteTicket {
    fn drop(&mut self) {
        if let Some(budget) = self.budget.take() {
            budget.release(self.size);
        }
    }
}

impl DownloadDiskBudget {
    pub const CHECK_INTERVAL_BYTES: u64 = 4 * MIB;
    pub const STRICT_NEAR_FLOOR_BYTES: u64 = 64 * MIB;

    pub fn new(path: impl Into<PathBuf>, keep_free_bytes: u64) -> Self {
        Self::with_disk_usage_fn(
            path,
            keep_free_bytes,
            Arc::new(crate::services::file_ops::disk_usage),
        )
    }

    pub fn with_disk_usage_fn(
        path: impl Into<PathBuf>,
        keep_free_bytes: u64,
        usage_fn: DiskUsageFn,
    ) -> Self {
        Self {
            path: path.into(),
            keep_free_bytes,
            usage_fn,
            inner: Arc::new(BudgetInner {
                reserved: Mutex::new(0),
            }),
        }
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn keep_free_bytes(&self) -> u64 {
        self.keep_free_bytes
    }

    pub fn reserved_bytes(&self) -> u64 {
        *self
            .inner
            .reserved
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    pub fn free_bytes(&self) -> u64 {
        (self.usage_fn)(&self.path).0
    }

    pub fn disk_usage_fn(&self) -> DiskUsageFn {
        self.usage_fn.clone()
    }

    fn release(&self, amount: u64) {
        if amount == 0 {
            return;
        }
        let mut reserved = self
            .inner
            .reserved
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        *reserved = reserved.saturating_sub(amount);
    }

    pub fn reserve(&self, expected_bytes: u64) -> Result<DiskReservationGuard, DiskSpaceError> {
        if self.keep_free_bytes == 0 {
            return Ok(DiskReservationGuard {
                core: Arc::new(ReservationCore {
                    budget: self.clone(),
                    active: false,
                    state: Mutex::new(GuardState {
                        remaining: 0,
                        last_free: 0,
                        written_since_check: 0,
                    }),
                }),
            });
        }
        let remaining = expected_bytes;
        let initial_free = {
            let mut reserved = self
                .inner
                .reserved
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            let initial_free = self.free_bytes();
            let needed = self
                .keep_free_bytes
                .saturating_add(*reserved)
                .saturating_add(remaining);
            if initial_free < needed {
                return Err(DiskSpaceError::new(
                    "磁盘余量不足，无法为此下载预留空间",
                    remaining,
                    false,
                ));
            }
            *reserved = reserved.saturating_add(remaining);
            initial_free
        };
        Ok(DiskReservationGuard {
            core: Arc::new(ReservationCore {
                budget: self.clone(),
                active: true,
                state: Mutex::new(GuardState {
                    remaining,
                    last_free: initial_free,
                    written_since_check: 0,
                }),
            }),
        })
    }
}

impl DiskReservationGuard {
    pub fn write_guard(&self, size: u64) -> Result<DiskWriteTicket, DiskSpaceError> {
        if !self.core.active {
            return Ok(DiskWriteTicket {
                budget: None,
                size: 0,
            });
        }
        let mut state = self
            .core
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let mut reserved = self
            .core
            .budget
            .inner
            .reserved
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let others = reserved.saturating_sub(state.remaining);
        let keep = self.core.budget.keep_free_bytes;
        let projected_free =
            state.last_free as i128 - state.written_since_check as i128 - size as i128;
        let projected_floor =
            keep as i128 + others as i128 + DownloadDiskBudget::STRICT_NEAR_FLOOR_BYTES as i128;
        let total_others = keep.saturating_add(others).saturating_add(size);
        // Unknown-length writes consume new budget. Sample and charge while holding
        // the same lock as reserve(), even far away from the free-space floor.
        if size > state.remaining
            || state.written_since_check.saturating_add(size)
                >= DownloadDiskBudget::CHECK_INTERVAL_BYTES
            || projected_free < projected_floor
        {
            let last_free = self.core.budget.free_bytes();
            state.last_free = last_free;
            state.written_since_check = 0;
            if last_free < total_others {
                return Err(DiskSpaceError::new(
                    "写入会低于磁盘保留空间，已保留下载断点",
                    size.max(state.remaining),
                    true,
                ));
            }
        }
        state.written_since_check = state.written_since_check.saturating_add(size);
        let reserved_for_write = size.min(state.remaining);
        state.remaining = state.remaining.saturating_sub(reserved_for_write);
        let extra = size.saturating_sub(reserved_for_write);
        *reserved = reserved.saturating_add(extra);
        Ok(DiskWriteTicket {
            budget: Some(self.core.budget.clone()),
            size,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DownloadCheckpoint {
    pub viewkey: String,
    pub quality: String,
    pub request_fingerprint: String,
    pub response_fingerprint: String,
    /// Raw ETag header value, preserving strong or weak form (`W/"..."`).
    pub etag: String,
    /// Raw HTTP-date Last-Modified validator, stored independently from `etag`.
    pub last_modified: String,
    pub total: u64,
    pub completed_ranges: Option<Vec<[u64; 2]>>,
}

impl DownloadCheckpoint {
    pub fn saved_bytes(&self, file_size: u64) -> u64 {
        if file_size > self.total {
            return 0;
        }
        let Some(ranges) = self.completed_ranges.as_ref() else {
            return file_size;
        };
        if let Some(last) = ranges.last()
            && last[1] > file_size
        {
            return 0;
        }
        ranges
            .iter()
            .map(|[start, end]| end.saturating_sub(*start))
            .sum()
    }

    /// True when the checkpoint carries a validator that can safely be used
    /// for a byte-range resume. A weak or malformed ETag is deliberately not
    /// sufficient on its own; a strong ETag or a valid HTTP-date is required.
    pub fn has_usable_validator(&self) -> bool {
        if !self.etag.is_empty() {
            return !strong_etag(&self.etag).is_empty()
                && (self.last_modified.is_empty()
                    || !http_date_validator(&self.last_modified).is_empty());
        }
        !http_date_validator(&self.last_modified).is_empty()
    }
}

fn fingerprint(url: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(url.as_bytes());
    hex::encode(hasher.finalize())
}

fn unquote_plus(value: &str) -> String {
    let replaced = value.replace('+', " ");
    crate::parsers::util::unquote(&replaced)
}

fn filter_query(query: &str) -> String {
    query
        .split('&')
        .filter(|part| !part.is_empty())
        .filter(|part| {
            let key = part.split('=').next().unwrap_or("");
            let decoded = unquote_plus(key).to_ascii_lowercase();
            !SIGNED_QUERY_KEYS.contains(&decoded.as_str())
        })
        .collect::<Vec<_>>()
        .join("&")
}

/// Compare origins, paths, and non-signing query parameters during explicit URL renewal.
pub fn media_resource(url: &str) -> String {
    let Ok(parsed) = urlsplit(url) else {
        return url.to_owned();
    };
    let query = filter_query(&parsed.query);
    let mut result = format!("{}://{}{}", parsed.scheme, parsed.netloc, parsed.path);
    if !query.is_empty() {
        result.push('?');
        result.push_str(&query);
    }
    if !parsed.fragment.is_empty() {
        result.push('#');
        result.push_str(&parsed.fragment);
    }
    result
}

/// Playlist identity resource (path + non-signing query parameters).
pub fn playlist_resource(url: &str) -> String {
    let Ok(parsed) = urlsplit(url) else {
        return url.to_owned();
    };
    let query = filter_query(&parsed.query);
    if query.is_empty() {
        parsed.path
    } else {
        format!("{}?{}", parsed.path, query)
    }
}

pub fn is_immutable_media_cdn(url: &str, site: Option<&str>) -> bool {
    let domains: &[&str] = match site {
        Some("pornhub") => &["phncdn.com"],
        Some("xhamster") => &["xhcdn.com", "ahcdn.com"],
        _ => return false,
    };
    let host = upstream_host(url, false);
    domains.iter().any(|domain| {
        host == *domain
            || host
                .strip_suffix(domain)
                .is_some_and(|prefix| prefix.ends_with('.'))
    })
}

pub fn strong_etag(value: &str) -> String {
    let candidate = value.trim();
    if candidate.len() < 2 || !candidate.starts_with('"') || !candidate.ends_with('"') {
        return String::new();
    }
    let inner = &candidate[1..candidate.len() - 1];
    if inner
        .chars()
        .any(|ch| ch == '"' || (ch as u32) <= 0x20 || (ch as u32) == 0x7f)
    {
        return String::new();
    }
    candidate.to_owned()
}

pub fn http_date_validator(value: &str) -> String {
    let candidate = value.trim();
    if candidate.is_empty()
        || candidate.chars().count() > 64
        || candidate
            .chars()
            .any(|ch| (ch as u32) < 0x20 || (ch as u32) == 0x7f)
    {
        return String::new();
    }
    let valid = chrono::DateTime::parse_from_rfc2822(candidate).is_ok()
        || chrono::NaiveDateTime::parse_from_str(candidate, "%A, %d-%b-%y %H:%M:%S GMT").is_ok()
        || chrono::NaiveDateTime::parse_from_str(candidate, "%a %b %d %H:%M:%S %Y").is_ok();
    if valid {
        candidate.to_owned()
    } else {
        String::new()
    }
}

pub fn valid_validator(value: &str) -> String {
    let strong = strong_etag(value);
    if !strong.is_empty() {
        return strong;
    }
    http_date_validator(value)
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ResponseValidators {
    /// Raw ETag header (strong or weak) when syntactically usable.
    pub etag: String,
    pub weak_etag: bool,
    /// True when an ETag header existed but could not be parsed.
    pub etag_rejected: bool,
    pub last_modified: String,
}

fn parse_etag(raw: &str) -> (String, bool, bool) {
    let candidate = raw.trim();
    if candidate.is_empty() {
        return (String::new(), false, false);
    }
    let weak = candidate.starts_with("W/") || candidate.starts_with("w/");
    let inner = if weak { &candidate[2..] } else { candidate };
    if strong_etag(inner).is_empty() {
        return (String::new(), false, true);
    }
    (candidate.to_owned(), weak, false)
}

/// Parse the response validators without collapsing a weak ETag into a date.
pub fn response_validators(headers: &wreq::header::HeaderMap) -> ResponseValidators {
    let (etag, weak_etag, etag_rejected) = parse_etag(header_str(headers, "ETag"));
    ResponseValidators {
        etag,
        weak_etag,
        etag_rejected,
        last_modified: http_date_validator(header_str(headers, "Last-Modified")),
    }
}

fn header_str<'a>(headers: &'a wreq::header::HeaderMap, name: &str) -> &'a str {
    headers
        .get(name)
        .and_then(|value| value.to_str().ok())
        .unwrap_or("")
}

pub fn response_validator(headers: &wreq::header::HeaderMap) -> (String, bool) {
    let validators = response_validators(headers);
    if !validators.etag.is_empty() {
        (validators.etag, validators.weak_etag)
    } else {
        (validators.last_modified, validators.etag_rejected)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum EntityRelation {
    Same,
    Changed,
    Unverifiable,
}

/// Compare the independently stored checkpoint validators with a response.
/// A recorded ETag always takes precedence over Last-Modified; a weak ETag
/// (or a weak/strong switch) never confirms byte identity.
fn checkpoint_entity_relation(
    checkpoint: &DownloadCheckpoint,
    response: &ResponseValidators,
) -> EntityRelation {
    let saved_etag = checkpoint.etag.trim();
    let saved_last_modified = checkpoint.last_modified.trim();
    let new_etag = response.etag.trim();
    let new_last_modified = response.last_modified.trim();
    if !saved_etag.is_empty() {
        if strong_etag(saved_etag).is_empty() {
            return EntityRelation::Unverifiable;
        }
        if new_etag.is_empty() || response.weak_etag || response.etag_rejected {
            return EntityRelation::Unverifiable;
        }
        if strong_etag(new_etag).is_empty() {
            return EntityRelation::Unverifiable;
        }
        if saved_etag != new_etag {
            return EntityRelation::Changed;
        }
        if !saved_last_modified.is_empty()
            && !new_last_modified.is_empty()
            && saved_last_modified != new_last_modified
        {
            return EntityRelation::Changed;
        }
        return EntityRelation::Same;
    }
    if http_date_validator(saved_last_modified).is_empty() {
        return EntityRelation::Unverifiable;
    }
    if !new_etag.is_empty() || response.etag_rejected {
        return EntityRelation::Unverifiable;
    }
    if new_last_modified.is_empty() {
        return EntityRelation::Unverifiable;
    }
    if saved_last_modified != new_last_modified {
        return EntityRelation::Changed;
    }
    EntityRelation::Same
}

/// Build an RFC-compatible `If-Range` value. Weak ETags are never sent.
fn checkpoint_if_range(checkpoint: &DownloadCheckpoint) -> String {
    let strong = strong_etag(&checkpoint.etag);
    if !strong.is_empty() {
        return strong;
    }
    http_date_validator(&checkpoint.last_modified)
}

fn checkpoint_path(path: &Path) -> PathBuf {
    let name = path
        .file_name()
        .map(|name| name.to_string_lossy().into_owned())
        .unwrap_or_default();
    path.with_file_name(format!("{name}.json"))
}

pub fn write_atomic_json(path: &Path, data: &Value) -> std::io::Result<()> {
    let parent = path.parent().unwrap_or_else(|| Path::new("."));
    let mut draft: Option<PathBuf> = None;
    let result = (|| -> std::io::Result<()> {
        let mut random = [0_u8; 8];
        rand::thread_rng().fill_bytes(&mut random);
        let draft_path = parent.join(format!(".checkpoint-{}", hex::encode(random)));
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&draft_path)?;
        draft = Some(draft_path);
        serde_json::to_writer(&mut file, data).map_err(std::io::Error::other)?;
        file.flush()?;
        let draft_ref = draft.clone();
        if let Some(draft_path) = draft_ref {
            for attempt in 0..5 {
                match std::fs::rename(&draft_path, path) {
                    Ok(()) => {
                        draft = None;
                        return Ok(());
                    }
                    Err(err)
                        if err.kind() == std::io::ErrorKind::PermissionDenied
                            && cfg!(windows)
                            && attempt < 4 =>
                    {
                        std::thread::sleep(Duration::from_millis(5 * (attempt + 1) as u64));
                    }
                    Err(err) => return Err(err),
                }
            }
        }
        Ok(())
    })();
    if let Some(draft_path) = draft {
        let _ = std::fs::remove_file(draft_path);
    }
    result
}

fn write_checkpoint(path: &Path, checkpoint: &DownloadCheckpoint) -> std::io::Result<()> {
    let mut data = Map::new();
    data.insert("version".to_owned(), Value::from(2));
    data.insert(
        "viewkey".to_owned(),
        Value::String(checkpoint.viewkey.clone()),
    );
    data.insert(
        "quality".to_owned(),
        Value::String(checkpoint.quality.clone()),
    );
    data.insert(
        "request_fingerprint".to_owned(),
        Value::String(checkpoint.request_fingerprint.clone()),
    );
    data.insert(
        "response_fingerprint".to_owned(),
        Value::String(checkpoint.response_fingerprint.clone()),
    );
    data.insert("etag".to_owned(), Value::String(checkpoint.etag.clone()));
    data.insert(
        "last_modified".to_owned(),
        Value::String(checkpoint.last_modified.clone()),
    );
    data.insert("total".to_owned(), Value::from(checkpoint.total));
    if let Some(ranges) = checkpoint.completed_ranges.as_ref() {
        let encoded: Vec<Value> = ranges
            .iter()
            .take(MAX_CHECKPOINT_RANGES)
            .map(|[start, end]| json!([start, end]))
            .collect();
        data.insert("completed_ranges".to_owned(), Value::Array(encoded));
    }
    write_atomic_json(&checkpoint_path(path), &Value::Object(data))
}

pub fn read_download_checkpoint(path: &Path) -> Option<DownloadCheckpoint> {
    let sidecar = checkpoint_path(path);
    let metadata = std::fs::symlink_metadata(&sidecar).ok()?;
    if metadata.file_type().is_symlink()
        || !metadata.file_type().is_file()
        || metadata.len() > MAX_CHECKPOINT_BYTES as u64
    {
        return None;
    }
    let mut file = File::open(&sidecar).ok()?;
    let opened = file.metadata().ok()?;
    if !opened.is_file() || opened.len() > MAX_CHECKPOINT_BYTES as u64 {
        return None;
    }
    let mut raw = Vec::new();
    Read::by_ref(&mut file)
        .take(MAX_CHECKPOINT_BYTES as u64 + 1)
        .read_to_end(&mut raw)
        .ok()?;
    if raw.len() > MAX_CHECKPOINT_BYTES {
        return None;
    }
    let text = String::from_utf8(raw).ok()?;
    let data: Value = serde_json::from_str(&text).ok()?;
    let object = data.as_object()?;
    if object.get("version").and_then(Value::as_i64) != Some(2) {
        return None;
    }
    for key in object.keys() {
        if !matches!(
            key.as_str(),
            "version"
                | "viewkey"
                | "quality"
                | "request_fingerprint"
                | "response_fingerprint"
                | "etag"
                | "last_modified"
                | "total"
                | "completed_ranges"
        ) {
            return None;
        }
    }
    let viewkey = object.get("viewkey")?.as_str()?.to_owned();
    let quality = object.get("quality")?.as_str()?.to_owned();
    let request_fingerprint = object.get("request_fingerprint")?.as_str()?.to_owned();
    let response_fingerprint = object.get("response_fingerprint")?.as_str()?.to_owned();
    let etag = object.get("etag")?.as_str()?.to_owned();
    let last_modified = object.get("last_modified")?.as_str()?.to_owned();
    let total = object.get("total")?.as_u64()?;
    if total > MAX_FILE_BYTES {
        return None;
    }
    let completed_ranges = match object.get("completed_ranges") {
        None | Some(Value::Null) => None,
        Some(Value::Array(items)) => {
            if items.len() > MAX_CHECKPOINT_RANGES {
                return None;
            }
            let mut ranges = Vec::with_capacity(items.len());
            let mut previous_end: i128 = -1;
            for item in items {
                let pair = item.as_array()?;
                if pair.len() != 2 {
                    return None;
                }
                let start = pair.first()?.as_u64()?;
                let end = pair.get(1)?.as_u64()?;
                if !(previous_end < start as i128 && (start as i128) < end as i128 && end <= total)
                {
                    return None;
                }
                previous_end = end as i128;
                ranges.push([start, end]);
            }
            Some(ranges)
        }
        Some(_) => return None,
    };
    Some(DownloadCheckpoint {
        viewkey,
        quality,
        request_fingerprint,
        response_fingerprint,
        etag,
        last_modified,
        total,
        completed_ranges,
    })
}

pub fn remove_download_checkpoint(path: &Path) {
    let _ = std::fs::remove_file(checkpoint_path(path));
}

fn range_chunk_size(total: u64) -> u64 {
    if total >= 256 * MIB {
        12 * MIB
    } else if total >= 64 * MIB {
        8 * MIB
    } else {
        RANGE_BYTES
    }
}

pub fn missing_ranges(total: u64, completed: &[[u64; 2]]) -> Vec<(u64, u64)> {
    let chunk = range_chunk_size(total);
    let mut result = Vec::new();
    let mut start = 0u64;
    let mut intervals: Vec<[u64; 2]> = completed.to_vec();
    intervals.push([total, total]);
    for [left, right] in intervals {
        let mut offset = start;
        while offset < left {
            let end = offset.saturating_add(chunk).min(left);
            result.push((offset, end));
            offset = end;
        }
        start = right;
    }
    result
}

pub fn add_completed_range(completed: &mut Vec<[u64; 2]>, mut start: u64, mut end: u64) {
    let mut left = 0usize;
    while left < completed.len() && completed[left][1] < start {
        left += 1;
    }
    let mut right = left;
    while right < completed.len() && completed[right][0] <= end {
        start = start.min(completed[right][0]);
        end = end.max(completed[right][1]);
        right += 1;
    }
    completed.splice(left..right, std::iter::once([start, end]));
}

fn response_range(headers: &wreq::header::HeaderMap) -> Result<(u64, u64, u64), String> {
    let raw = header_str(headers, "Content-Range").trim();
    let captures = SATISFIED_RANGE_RE
        .captures(raw)
        .ok_or_else(|| "HTTP 206 缺少有效的字节范围".to_owned())?;
    let start = captures
        .get(1)
        .and_then(|m| m.as_str().parse::<u64>().ok())
        .ok_or_else(|| "HTTP 206 缺少有效的字节范围".to_owned())?;
    let last = captures
        .get(2)
        .and_then(|m| m.as_str().parse::<u64>().ok())
        .ok_or_else(|| "HTTP 206 缺少有效的字节范围".to_owned())?;
    let total = captures
        .get(3)
        .and_then(|m| m.as_str().parse::<u64>().ok())
        .ok_or_else(|| "HTTP 206 缺少有效的字节范围".to_owned())?;
    let end = last
        .checked_add(1)
        .ok_or_else(|| "HTTP 206 返回了无效的字节区间".to_owned())?;
    if !(start < end && end <= total && total <= MAX_FILE_BYTES) {
        return Err("HTTP 206 返回了无效的字节区间".to_owned());
    }
    if headers.contains_key(wreq::header::CONTENT_LENGTH)
        && content_length_header(headers) != Some(end - start)
    {
        return Err("HTTP 206 响应体长度与字节区间不符".to_owned());
    }
    Ok((start, end, total))
}

struct ProgressState {
    callback: Option<ProgressCallback>,
    downloaded: u64,
    total: u64,
    window: VecDeque<(f64, u64)>,
    window_bytes: u64,
    last_tick: f64,
    started: Instant,
}

#[derive(Clone)]
struct ProgressTracker {
    inner: Arc<Mutex<ProgressState>>,
}

impl ProgressTracker {
    fn new(callback: Option<ProgressCallback>, downloaded: u64, total: u64) -> Self {
        let tracker = Self {
            inner: Arc::new(Mutex::new(ProgressState {
                callback,
                downloaded,
                total,
                window: VecDeque::new(),
                window_bytes: 0,
                last_tick: 0.0,
                started: Instant::now(),
            })),
        };
        if let Some(callback) = tracker
            .inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .callback
            .clone()
        {
            callback(downloaded, total, 0.0);
        }
        tracker
    }

    fn advance(&self, count: u64) {
        let mut state = self
            .inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        state.downloaded = state.downloaded.saturating_add(count);
        let Some(callback) = state.callback.clone() else {
            return;
        };
        let now = state.started.elapsed().as_secs_f64();
        if count > 0 {
            if let Some(last) = state.window.back_mut() {
                if now - last.0 < 0.1 {
                    last.1 = last.1.saturating_add(count);
                } else {
                    state.window.push_back((now, count));
                }
            } else {
                state.window.push_back((now, count));
            }
            state.window_bytes = state.window_bytes.saturating_add(count);
        }
        let cutoff = now - 2.0;
        while let Some(front) = state.window.front() {
            if front.0 < cutoff {
                if let Some((_, old)) = state.window.pop_front() {
                    state.window_bytes = state.window_bytes.saturating_sub(old);
                }
            } else {
                break;
            }
        }
        if state.last_tick > 0.0 && (now - state.last_tick) < 0.25 {
            return;
        }
        let speed = if let Some(front) = state.window.front() {
            let span = (now - front.0).max(0.25);
            (state.window_bytes as f64 / span).max(0.0)
        } else {
            0.0
        };
        state.last_tick = now;
        let downloaded = state.downloaded;
        let total = state.total;
        drop(state);
        callback(downloaded, total, speed);
    }
}

struct FileSink {
    file: File,
    position: u64,
}

enum WriteError {
    Disk(DiskSpaceError),
    Io(std::io::Error),
}

#[derive(Debug, Error)]
enum DownloadError {
    #[error("HTTP {0}")]
    HttpStatus(u16),
    #[error("{0}")]
    RangeMismatch(String),
    #[error("{0}")]
    RetrySingleStream(String),
    #[error("{0}")]
    StaleCheckpoint(String),
    #[error("{0}")]
    Policy(String),
    #[error("{0}")]
    Value(String),
    #[error("{0}")]
    Transport(&'static str),
    #[error("{0}")]
    Io(std::io::Error),
    #[error("{0}")]
    Disk(DiskSpaceError),
    #[error("已取消")]
    Cancelled,
}

impl From<DiskSpaceError> for DownloadError {
    fn from(value: DiskSpaceError) -> Self {
        Self::Disk(value)
    }
}

impl From<std::io::Error> for DownloadError {
    fn from(value: std::io::Error) -> Self {
        Self::Io(value)
    }
}

async fn spawn_io<T, F>(f: F) -> std::io::Result<T>
where
    T: Send + 'static,
    F: FnOnce() -> std::io::Result<T> + Send + 'static,
{
    match tokio::task::spawn_blocking(f).await {
        Ok(result) => result,
        Err(error) => Err(std::io::Error::other(format!(
            "blocking task failed: {error}"
        ))),
    }
}

async fn cancellable_future<T>(
    flag: &CancelFlag,
    future: impl std::future::Future<Output = T>,
) -> Option<T> {
    if flag.is_cancelled() {
        return None;
    }
    tokio::pin!(future);
    tokio::select! {
        result = &mut future => Some(result),
        _ = flag.cancelled() => None,
    }
}

async fn cancellable_sleep(flag: &CancelFlag, seconds: f64) -> bool {
    if flag.is_cancelled() {
        return false;
    }
    if seconds <= 0.0 {
        return !flag.is_cancelled();
    }
    tokio::select! {
        _ = tokio::time::sleep(Duration::from_secs_f64(seconds)) => true,
        _ = flag.cancelled() => false,
    }
}

#[derive(Default)]
pub struct ProbeDownloadOptions<'a> {
    pub referer_url: &'a str,
    pub cookie_str: &'a str,
    pub proxy_url: Option<&'a str>,
    pub timeout: Option<Duration>,
    pub site: Option<&'a str>,
}

/// Read total media size with a one-byte Range request without downloading the file.
pub async fn probe_download_size(
    download_url: &str,
    options: &ProbeDownloadOptions<'_>,
    status_out: Option<&mut Option<u16>>,
) -> Option<u64> {
    if download_url.is_empty() {
        return None;
    }
    if download_url.to_lowercase().contains(".m3u8") {
        return None;
    }
    let mut headers: Vec<(String, String)> = DOWNLOAD_HEADERS
        .iter()
        .map(|(name, value)| ((*name).to_owned(), (*value).to_owned()))
        .collect();
    let referer = if options.referer_url.is_empty() {
        "https://www.pornhub.com/"
    } else {
        options.referer_url
    };
    headers.push(("Referer".to_owned(), referer.to_owned()));
    headers.push(("Range".to_owned(), "bytes=0-0".to_owned()));
    if !options.cookie_str.is_empty() {
        headers.push(("Cookie".to_owned(), options.cookie_str.to_owned()));
    }
    let client = build_media_client(options.proxy_url).ok()?;
    let timeout = options.timeout.unwrap_or(Duration::from_secs(20));
    let media =
        media_http::open_media_response(&client, download_url, &headers, options.site, timeout)
            .await
            .ok()?;
    let status = media.response.status().as_u16();
    if let Some(out) = status_out {
        *out = Some(status);
    }
    if status == 206 {
        let content_range = header_str(media.response.headers(), "Content-Range").trim();
        let captures = SATISFIED_RANGE_RE.captures(content_range)?;
        if captures.get(1)?.as_str() == "0" && captures.get(2)?.as_str() == "0" {
            let total = captures.get(3)?.as_str().parse::<u64>().ok()?;
            return (total > 0).then_some(total);
        }
        return None;
    }
    if status == 200 {
        let length = content_length_header(media.response.headers())?;
        return (length > 0).then_some(length);
    }
    None
}

/// Options for a resumable MP4 download.
#[derive(Clone)]
pub struct Mp4DownloadOptions {
    pub parse_ctx: Option<Arc<TaskHttpContext>>,
    pub selectors: SelectorSettings,
    pub viewkey: String,
    pub title: String,
    pub download_url: String,
    pub page_url: String,
    pub referer_url: String,
    pub quality: String,
    pub download_dir: PathBuf,
    pub temp_dir: PathBuf,
    pub partial_path: Option<PathBuf>,
    pub replace_existing: bool,
    pub disk_budget: Option<DownloadDiskBudget>,
    pub cookie_str: String,
    pub proxy_url: Option<String>,
    pub preferred_qualities: Option<BTreeSet<String>>,
    pub xh_preferred_codec: String,
    pub max_attempts: i64,
    pub retry_delay_base: f64,
    pub retry_delay_max: f64,
    pub request_timeout: Option<f64>,
    pub min_file_size_bytes: u64,
    pub range_connections: usize,
    pub range_semaphore: Option<Arc<Semaphore>>,
    pub min_multi_range_bytes: u64,
    pub cancel_event: Option<CancelFlag>,
    pub on_progress: Option<ProgressCallback>,
    pub on_log: Option<LogCallback>,
    pub checkpoint_write_interval: f64,
}

impl Default for Mp4DownloadOptions {
    fn default() -> Self {
        Self {
            parse_ctx: None,
            selectors: SelectorSettings::default(),
            viewkey: String::new(),
            title: String::new(),
            download_url: String::new(),
            page_url: String::new(),
            referer_url: String::new(),
            quality: String::new(),
            download_dir: PathBuf::new(),
            temp_dir: PathBuf::new(),
            partial_path: None,
            replace_existing: false,
            disk_budget: None,
            cookie_str: String::new(),
            proxy_url: None,
            preferred_qualities: None,
            xh_preferred_codec: "h264".to_owned(),
            max_attempts: 3,
            retry_delay_base: 2.0,
            retry_delay_max: 10.0,
            request_timeout: None,
            min_file_size_bytes: 10_240,
            range_connections: 1,
            range_semaphore: None,
            min_multi_range_bytes: 24 * MIB,
            cancel_event: None,
            on_progress: None,
            on_log: None,
            checkpoint_write_interval: DEFAULT_CHECKPOINT_WRITE_INTERVAL,
        }
    }
}

pub type DownloadMp4Options = Mp4DownloadOptions;

#[derive(Default)]
struct LastProgress {
    downloaded: u64,
    total: u64,
    speed: f64,
}

struct Mp4DownloadContext {
    options: Mp4DownloadOptions,
    stop: CancelFlag,
    client: wreq::Client,
    part: PathBuf,
    default_part: PathBuf,
    base_name: String,
    url: String,
    referer: String,
    current_quality: String,
    disk: DownloadDiskBudget,
    owned_parts: HashSet<PathBuf>,
    superseded_parts: HashSet<PathBuf>,
    force_fresh: bool,
    parallel_enabled: bool,
    validated_response_url: String,
    renewed_from: Option<(String, String)>,
    connections: usize,
    site: Option<String>,
    last_progress: Arc<Mutex<LastProgress>>,
}

#[derive(Clone)]
struct RangeRequestConfig {
    client: wreq::Client,
    url: String,
    referer: String,
    cookie_str: String,
    site: Option<String>,
    timeout: Duration,
    stop: CancelFlag,
    part: PathBuf,
    checkpoint: DownloadCheckpoint,
    guard: DiskReservationGuard,
    tracker: ProgressTracker,
    semaphore: Option<Arc<Semaphore>>,
}

async fn acquire_range_slot(
    semaphore: Option<&Arc<Semaphore>>,
    stop: &CancelFlag,
) -> Result<Option<tokio::sync::OwnedSemaphorePermit>, DownloadError> {
    let Some(semaphore) = semaphore else {
        return Ok(None);
    };
    tokio::select! {
        biased;
        _ = stop.cancelled() => Err(DownloadError::Cancelled),
        permit = semaphore.clone().acquire_owned() => {
            permit.map(Some).map_err(|_| DownloadError::Cancelled)
        }
    }
}

async fn open_sink(
    path: PathBuf,
    position: u64,
    truncate: bool,
) -> std::io::Result<Arc<Mutex<FileSink>>> {
    spawn_io(move || {
        let mut options = OpenOptions::new();
        options.write(true).read(true).create(true);
        if truncate {
            options.truncate(true);
        }
        let mut file = options.open(&path)?;
        file.seek(SeekFrom::Start(position))?;
        Ok(Arc::new(Mutex::new(FileSink { file, position })))
    })
    .await
}

async fn seek_sink(sink: &Arc<Mutex<FileSink>>, position: u64) -> std::io::Result<()> {
    let sink = sink.clone();
    spawn_io(move || {
        let mut guard = sink.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        guard.file.seek(SeekFrom::Start(position))?;
        guard.position = position;
        Ok(())
    })
    .await
}

async fn write_sink_chunk<B>(
    sink: &Arc<Mutex<FileSink>>,
    guard: &DiskReservationGuard,
    data: B,
) -> Result<B, WriteError>
where
    B: AsRef<[u8]> + Send + 'static,
{
    let sink = sink.clone();
    let guard = guard.clone();
    match tokio::task::spawn_blocking(move || -> Result<B, WriteError> {
        let mut sink_guard = sink.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        let slice = data.as_ref();
        let length = slice.len() as u64;
        let ticket = guard.write_guard(length).map_err(WriteError::Disk)?;
        sink_guard.file.write_all(slice).map_err(WriteError::Io)?;
        drop(ticket);
        sink_guard.position = sink_guard.position.saturating_add(length);
        Ok(data)
    })
    .await
    {
        Ok(result) => result,
        Err(error) => Err(WriteError::Io(std::io::Error::other(format!(
            "write task failed: {error}"
        )))),
    }
}

async fn flush_mp4_pending(
    sink: &Arc<Mutex<FileSink>>,
    guard: &DiskReservationGuard,
    tracker: &ProgressTracker,
    pending: &mut Vec<u8>,
) -> Result<bool, DownloadError> {
    if pending.is_empty() {
        return Ok(false);
    }
    let length = pending.len() as u64;
    let buf = std::mem::take(pending);
    match write_sink_chunk(sink, guard, buf).await {
        Ok(mut returned) => {
            returned.clear();
            *pending = returned;
            tracker.advance(length);
            Ok(true)
        }
        Err(WriteError::Disk(err)) => Err(DownloadError::Disk(err)),
        Err(WriteError::Io(err)) => Err(DownloadError::Io(err)),
    }
}

async fn save_checkpoint(path: PathBuf, checkpoint: DownloadCheckpoint) -> std::io::Result<()> {
    spawn_io(move || write_checkpoint(&path, &checkpoint)).await
}

#[allow(clippy::too_many_arguments)]
async fn stream_mp4_body(
    response: wreq::Response,
    sink: Arc<Mutex<FileSink>>,
    expected: Option<u64>,
    guard: DiskReservationGuard,
    tracker: ProgressTracker,
    stop: CancelFlag,
    chunk_size: usize,
    idle_timeout: Duration,
    mut initial_checkpoint: Option<(PathBuf, DownloadCheckpoint)>,
) -> Result<u64, DownloadError> {
    let mut received = 0u64;
    let mut stream = response.bytes_stream();
    let mut idle_deadline = tokio::time::Instant::now() + idle_timeout;
    let chunk_limit = chunk_size.max(1);
    let flush_threshold = expected
        .map(|value| value.min(chunk_limit as u64) as usize)
        .unwrap_or(chunk_limit)
        .max(1);
    let mut pending: Vec<u8> = Vec::new();
    let mut wrote_any = false;
    let mut last_flush = Instant::now();
    loop {
        // Flushing a short batch must not restart the upstream idle timeout.
        let flush_at = tokio::time::Instant::from_std(last_flush + STREAM_FLUSH_INTERVAL);
        let next = tokio::select! {
            biased;
            _ = stop.cancelled() => {
                flush_mp4_pending(&sink, &guard, &tracker, &mut pending).await?;
                return Err(DownloadError::Cancelled);
            }
            _ = tokio::time::sleep_until(idle_deadline) => {
                flush_mp4_pending(&sink, &guard, &tracker, &mut pending).await?;
                return Err(DownloadError::Transport("TimeoutError"));
            }
            _ = tokio::time::sleep_until(flush_at), if !pending.is_empty() => {
                flush_mp4_pending(&sink, &guard, &tracker, &mut pending).await?;
                last_flush = Instant::now();
                continue;
            }
            item = stream.next() => item,
        };
        let Some(item) = next else {
            break;
        };
        let bytes = match item {
            Ok(bytes) => bytes,
            Err(_) => {
                // Flush already-received buffered bytes so single-stream resume preserves progress.
                flush_mp4_pending(&sink, &guard, &tracker, &mut pending).await?;
                return Err(DownloadError::Transport("ClientError"));
            }
        };
        if bytes.is_empty() {
            continue;
        }
        idle_deadline = tokio::time::Instant::now() + idle_timeout;
        if let Some((path, checkpoint)) = initial_checkpoint.take() {
            save_checkpoint(path, checkpoint).await?;
        }
        let chunk_len = bytes.len() as u64;
        if let Some(expected) = expected
            && received.saturating_add(chunk_len) > expected
        {
            return Err(DownloadError::RangeMismatch(
                "下载响应超过声明的字节范围".to_owned(),
            ));
        }
        received = received.saturating_add(chunk_len);

        if (!wrote_any || bytes.len() >= flush_threshold) && pending.is_empty() {
            let mut offset = 0usize;
            while offset < bytes.len() {
                if stop.is_cancelled() {
                    return Err(DownloadError::Cancelled);
                }
                let end = offset.saturating_add(chunk_limit).min(bytes.len());
                let slice = bytes.slice(offset..end);
                let slice_len = slice.len() as u64;
                match write_sink_chunk(&sink, &guard, slice).await {
                    Ok(_) => {}
                    Err(WriteError::Disk(err)) => return Err(DownloadError::Disk(err)),
                    Err(WriteError::Io(err)) => return Err(DownloadError::Io(err)),
                }
                tracker.advance(slice_len);
                wrote_any = true;
                last_flush = Instant::now();
                offset = end;
            }
            continue;
        }

        if pending.capacity() < flush_threshold {
            pending.reserve_exact(flush_threshold.saturating_sub(pending.len()));
        }
        let mut offset = 0usize;
        while offset < bytes.len() {
            let remaining = bytes.len() - offset;
            if pending.is_empty() && remaining >= flush_threshold {
                if stop.is_cancelled() {
                    return Err(DownloadError::Cancelled);
                }
                let end = offset.saturating_add(chunk_limit).min(bytes.len());
                let slice = bytes.slice(offset..end);
                let slice_len = slice.len() as u64;
                match write_sink_chunk(&sink, &guard, slice).await {
                    Ok(_) => {}
                    Err(WriteError::Disk(err)) => return Err(DownloadError::Disk(err)),
                    Err(WriteError::Io(err)) => return Err(DownloadError::Io(err)),
                }
                tracker.advance(slice_len);
                wrote_any = true;
                last_flush = Instant::now();
                offset = end;
                continue;
            }
            let take = flush_threshold.saturating_sub(pending.len()).min(remaining);
            pending.extend_from_slice(&bytes[offset..offset + take]);
            offset += take;
            if pending.len() >= flush_threshold {
                flush_mp4_pending(&sink, &guard, &tracker, &mut pending).await?;
                wrote_any = true;
                last_flush = Instant::now();
            }
        }
    }
    flush_mp4_pending(&sink, &guard, &tracker, &mut pending).await?;
    if let Some(expected) = expected
        && received != expected
    {
        return Err(DownloadError::Transport("ClientPayloadError"));
    }
    Ok(received)
}

#[allow(clippy::too_many_arguments)]
async fn media_request(
    client: &wreq::Client,
    url: &str,
    referer: &str,
    cookie_str: &str,
    site: Option<&str>,
    timeout: Duration,
    start: Option<u64>,
    end: Option<u64>,
    etag: &str,
) -> Result<MediaResponse, MediaHttpError> {
    let mut headers = media_request_headers(referer, cookie_str);
    if let Some(start) = start {
        let range_end = match end {
            Some(end) => end.saturating_sub(1).to_string(),
            None => String::new(),
        };
        headers.push(("Range".to_owned(), format!("bytes={start}-{range_end}")));
        let if_range = valid_validator(etag);
        if !if_range.is_empty() {
            headers.push(("If-Range".to_owned(), if_range));
        }
    }
    media_http::open_media_response(client, url, &headers, site, timeout).await
}

fn map_media_error(error: MediaHttpError) -> DownloadError {
    match error {
        MediaHttpError::Policy(message) => DownloadError::Policy(message),
        MediaHttpError::InvalidProxy(message) => DownloadError::Value(message),
        MediaHttpError::Request(message) => {
            if message == "TimeoutError" {
                DownloadError::Transport("TimeoutError")
            } else {
                DownloadError::Transport("ClientError")
            }
        }
    }
}

impl Mp4DownloadContext {
    fn emit(&self, level: &str, message: &str) {
        if let Some(callback) = self.options.on_log.as_ref() {
            callback(level, message);
        }
    }

    fn report_progress(&self, downloaded: u64, total: u64, speed: f64) {
        {
            let mut state = self
                .last_progress
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            state.downloaded = downloaded;
            state.total = total;
            state.speed = if speed.is_finite() {
                speed.max(0.0)
            } else {
                0.0
            };
        }
        if let Some(callback) = self.options.on_progress.as_ref() {
            callback(downloaded, total, speed);
        }
    }

    fn progress_callback(&self) -> Option<ProgressCallback> {
        let state = self.last_progress.clone();
        let on_progress = self.options.on_progress.clone();
        on_progress.map(|callback| {
            Arc::new(move |downloaded: u64, total: u64, speed: f64| {
                {
                    let mut last = state
                        .lock()
                        .unwrap_or_else(|poisoned| poisoned.into_inner());
                    last.downloaded = downloaded;
                    last.total = total;
                    last.speed = if speed.is_finite() {
                        speed.max(0.0)
                    } else {
                        0.0
                    };
                }
                callback(downloaded, total, speed);
            }) as ProgressCallback
        })
    }

    async fn incomplete(
        &self,
        error: impl Into<String>,
        cancelled: bool,
        disk_wait_bytes: u64,
        disk_wait: bool,
        retryable: bool,
    ) -> DownloadOutcome {
        let part = self.part.clone();
        let size = spawn_io(move || {
            let size = std::fs::metadata(&part).map(|meta| meta.len()).unwrap_or(0);
            if size == 0 {
                return Ok(0u64);
            }
            if let Some(checkpoint) = read_download_checkpoint(&part)
                && checkpoint.completed_ranges.is_some()
            {
                return Ok(checkpoint.saved_bytes(size));
            }
            Ok(size)
        })
        .await
        .unwrap_or(0);
        if size == 0 && self.owned_parts.contains(&self.part) {
            let part = self.part.clone();
            let _ = spawn_io(move || {
                let _ = std::fs::remove_file(&part);
                remove_download_checkpoint(&part);
                Ok(())
            })
            .await;
        }
        DownloadOutcome {
            success: false,
            cancelled,
            local_path: None,
            temp_path: (size > 0).then(|| self.part.clone()),
            file_size: size,
            quality: self.current_quality.clone(),
            download_url: self.url.clone(),
            error: error.into(),
            disk_wait_bytes,
            disk_wait: disk_wait || disk_wait_bytes > 0,
            retryable,
        }
    }

    async fn new_part(&self) -> std::io::Result<PathBuf> {
        let default_part = self.default_part.clone();
        let exists = spawn_io(move || Ok(std::fs::symlink_metadata(&default_part).is_ok())).await?;
        if !exists {
            return Ok(self.default_part.clone());
        }
        let temp_dir = self.options.temp_dir.clone();
        let base_name = self.base_name.clone();
        spawn_io(move || {
            for _ in 0..32 {
                let mut random = [0_u8; 8];
                rand::thread_rng().fill_bytes(&mut random);
                let candidate =
                    temp_dir.join(format!("{base_name}.{}.mp4.tmp", hex::encode(random)));
                match OpenOptions::new()
                    .write(true)
                    .create_new(true)
                    .open(&candidate)
                {
                    Ok(_) => return Ok(candidate),
                    Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => continue,
                    Err(err) => return Err(err),
                }
            }
            Err(std::io::Error::new(
                std::io::ErrorKind::AlreadyExists,
                "unable to allocate temporary part file",
            ))
        })
        .await
    }

    async fn fresh_part(&mut self) -> std::io::Result<()> {
        let is_symlink = {
            let part = self.part.clone();
            spawn_io(move || {
                Ok(std::fs::symlink_metadata(&part)
                    .map(|meta| meta.file_type().is_symlink())
                    .unwrap_or(false))
            })
            .await?
        };
        if is_symlink {
            self.part = self.new_part().await?;
        } else {
            let size = {
                let part = self.part.clone();
                spawn_io(move || Ok(std::fs::metadata(&part).map(|meta| meta.len()).unwrap_or(0)))
                    .await?
            };
            if size > 0 {
                let part = self.part.clone();
                let previous = spawn_io(move || Ok(read_download_checkpoint(&part))).await?;
                let has_ranges = previous
                    .as_ref()
                    .is_some_and(|checkpoint| checkpoint.completed_ranges.is_some());
                if !self.owned_parts.contains(&self.part) || has_ranges {
                    if let Some(previous) = previous.as_ref()
                        && previous.viewkey == self.options.viewkey
                        && normalized_quality(&previous.quality)
                            == normalized_quality(&self.current_quality)
                    {
                        self.superseded_parts.insert(self.part.clone());
                    }
                    self.part = self.new_part().await?;
                    self.emit(
                        "INFO",
                        &format!("无法安全续接，保留原断点并重新下载: {}", self.options.title),
                    );
                }
            }
        }
        self.owned_parts.insert(self.part.clone());
        self.force_fresh = false;
        Ok(())
    }

    async fn refresh_link(&mut self) -> bool {
        let Some(parse_ctx) = self.options.parse_ctx.clone() else {
            return false;
        };
        let target_page = if !self.options.page_url.is_empty() {
            self.options.page_url.clone()
        } else {
            self.referer.clone()
        };
        let part = self.part.clone();
        let part_size =
            spawn_io(move || Ok(std::fs::metadata(&part).map(|meta| meta.len()).unwrap_or(0)))
                .await
                .unwrap_or(0);
        let locked = if part_size > 0 {
            normalized_quality(&self.current_quality)
        } else {
            String::new()
        };
        let filters = if !locked.is_empty() {
            let mut set = BTreeSet::new();
            set.insert(locked.clone());
            Some(set)
        } else {
            self.options.preferred_qualities.clone()
        };
        let mut fetch_options = DetailFetchOptions::default()
            .xh_preferred_codec(self.options.xh_preferred_codec.clone());
        if let Some(filters) = filters.clone() {
            fetch_options = fetch_options.preferred_qualities(filters);
        }
        if let Some(timeout) = self.options.request_timeout {
            fetch_options = fetch_options.timeout_secs(timeout);
        }
        let mut detail = fetch_single_video_detail(
            &parse_ctx,
            &target_page,
            &self.options.selectors,
            &fetch_options,
        )
        .await;
        let has_url = detail
            .download_url
            .as_deref()
            .is_some_and(|url| !url.trim().is_empty());
        if !has_url && filters != self.options.preferred_qualities {
            let mut fallback = DetailFetchOptions::default()
                .xh_preferred_codec(self.options.xh_preferred_codec.clone());
            if let Some(preferred) = self.options.preferred_qualities.clone() {
                fallback = fallback.preferred_qualities(preferred);
            }
            if let Some(timeout) = self.options.request_timeout {
                fallback = fallback.timeout_secs(timeout);
            }
            detail = fetch_single_video_detail(
                &parse_ctx,
                &target_page,
                &self.options.selectors,
                &fallback,
            )
            .await;
        }
        let Some(detail_url) = detail
            .download_url
            .clone()
            .filter(|url| !url.trim().is_empty())
        else {
            return false;
        };
        let refreshed_fmt = detail.video_format.trim().to_lowercase();
        let refreshed_path = urlsplit(&detail_url)
            .map(|parsed| parsed.path.to_lowercase())
            .unwrap_or_default();
        if refreshed_fmt == "hls" || refreshed_path.contains(".m3u8") {
            return false;
        }
        let detail_quality = if detail.quality.is_empty() {
            self.current_quality.clone()
        } else {
            detail.quality.clone()
        };
        self.renewed_from = if !self.url.is_empty()
            && !locked.is_empty()
            && detail.viewkey == self.options.viewkey
            && normalized_quality(&detail_quality) == locked
        {
            let response_url = if self.validated_response_url.is_empty() {
                self.url.clone()
            } else {
                self.validated_response_url.clone()
            };
            Some((self.url.clone(), response_url))
        } else {
            None
        };
        self.url = detail_url;
        if !detail.referer_url.is_empty() {
            self.referer = detail.referer_url;
        }
        if !detail.quality.is_empty() {
            self.current_quality = detail.quality;
        }
        true
    }

    async fn media_request(
        &self,
        start: Option<u64>,
        end: Option<u64>,
        etag: &str,
    ) -> Result<MediaResponse, MediaHttpError> {
        let timeout =
            Duration::from_secs_f64(self.options.request_timeout.unwrap_or(300.0).max(1.0));
        media_request(
            &self.client,
            &self.url,
            &self.referer,
            &self.options.cookie_str,
            self.site.as_deref(),
            timeout,
            start,
            end,
            etag,
        )
        .await
    }

    async fn receive_remaining_ranges(
        &mut self,
        checkpoint: DownloadCheckpoint,
        completed: Vec<[u64; 2]>,
        guard: DiskReservationGuard,
        tracker: ProgressTracker,
    ) -> Result<(), DownloadError> {
        if completed == vec![[0, checkpoint.total]] {
            return Ok(());
        }
        let requests = missing_ranges(checkpoint.total, &completed);
        let queue = Arc::new(tokio::sync::Mutex::new(VecDeque::from(requests)));
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        let workers_stop = CancelFlag::new();
        let timeout =
            Duration::from_secs_f64(self.options.request_timeout.unwrap_or(300.0).max(1.0));
        let config = RangeRequestConfig {
            client: self.client.clone(),
            url: self.url.clone(),
            referer: self.referer.clone(),
            cookie_str: self.options.cookie_str.clone(),
            site: self.site.clone(),
            timeout,
            stop: workers_stop.clone(),
            part: self.part.clone(),
            checkpoint: checkpoint.clone(),
            guard,
            tracker,
            semaphore: self.options.range_semaphore.clone(),
        };
        let mut join_set = tokio::task::JoinSet::new();
        for _ in 0..self.connections.max(1) {
            join_set.spawn(range_worker_with_completed(
                config.clone(),
                queue.clone(),
                tx.clone(),
            ));
        }
        drop(tx);

        // Only the coordinator writes checkpoints. Never abort a worker in the
        // middle of spawn_blocking: drain writes before retrying the same file.
        let mut snapshot = checkpoint;
        let mut final_completed = completed;
        let mut first_error = None;
        let interval = Duration::try_from_secs_f64(self.options.checkpoint_write_interval)
            .unwrap_or(Duration::ZERO)
            .min(Duration::from_secs(86400));
        let mut next_write = tokio::time::Instant::now() + interval;
        let mut version = 0u64;
        let mut saved_version = 0u64;
        let mut receiving = true;
        while receiving || !join_set.is_empty() {
            tokio::select! {
                _ = self.stop.cancelled(), if first_error.is_none() => {
                    first_error = Some(DownloadError::Cancelled);
                }
                update = rx.recv(), if receiving => {
                    if let Some((start, end)) = update {
                        add_completed_range(&mut final_completed, start, end);
                        version += 1;
                    } else {
                        receiving = false;
                    }
                }
                result = join_set.join_next(), if !join_set.is_empty() => {
                    let error = match result {
                        Some(Ok(Err(error))) => Some(error),
                        Some(Err(error)) => Some(DownloadError::Io(std::io::Error::other(error))),
                        _ => None,
                    };
                    if first_error.is_none() {
                        first_error = error;
                    }
                }
                _ = tokio::time::sleep_until(next_write),
                    if version != saved_version && first_error.is_none() => {
                    snapshot.completed_ranges = Some(final_completed.clone());
                    if let Err(error) = save_checkpoint(self.part.clone(), snapshot.clone()).await {
                        first_error = Some(DownloadError::Io(error));
                    } else {
                        saved_version = version;
                        next_write = tokio::time::Instant::now() + interval;
                    }
                }
            }
            if first_error.is_some() {
                workers_stop.cancel();
            }
        }
        if version != saved_version {
            snapshot.completed_ranges = Some(final_completed.clone());
            save_checkpoint(self.part.clone(), snapshot.clone()).await?;
        }
        if let Some(error) = first_error {
            return Err(error);
        }
        if final_completed != vec![[0, snapshot.total]] {
            return Err(DownloadError::Transport("ClientPayloadError"));
        }
        Ok(())
    }

    async fn receive_once(&mut self, allow_probe: bool) -> Result<ReceiveStep, DownloadError> {
        let part_symlink = {
            let part = self.part.clone();
            spawn_io(move || {
                Ok(std::fs::symlink_metadata(&part)
                    .map(|meta| meta.file_type().is_symlink())
                    .unwrap_or(false))
            })
            .await?
        };
        let mut offset = if part_symlink {
            0
        } else {
            let part = self.part.clone();
            spawn_io(move || Ok(std::fs::metadata(&part).map(|meta| meta.len()).unwrap_or(0)))
                .await?
        };
        let mut checkpoint = if offset > 0 && !self.force_fresh {
            let part = self.part.clone();
            spawn_io(move || Ok(read_download_checkpoint(&part))).await?
        } else {
            None
        };
        let request_fingerprint = fingerprint(&self.url);
        let renewed = match (self.renewed_from.as_ref(), checkpoint.as_ref()) {
            (Some((old_url, old_response)), Some(cp)) => {
                cp.request_fingerprint == fingerprint(old_url)
                    && cp.response_fingerprint == fingerprint(old_response)
                    && media_resource(old_url) == media_resource(&self.url)
            }
            _ => false,
        };
        if let Some(cp) = checkpoint.as_ref() {
            let valid = cp.viewkey == self.options.viewkey
                && normalized_quality(&cp.quality) == normalized_quality(&self.current_quality)
                && (cp.request_fingerprint == request_fingerprint || renewed)
                && cp.has_usable_validator()
                && offset > 0
                && offset <= cp.total
                && cp
                    .completed_ranges
                    .as_ref()
                    .is_none_or(|ranges| ranges.last().is_none_or(|last| last[1] <= offset));
            if !valid {
                self.emit(
                    "INFO",
                    &format!(
                        "{}: 断点校验标记缺失或不可用于续传，丢弃旧进度重新下载",
                        self.options.title
                    ),
                );
                checkpoint = None;
                offset = 0;
            }
        } else {
            offset = 0;
        }
        let sparse = checkpoint
            .as_ref()
            .is_some_and(|cp| cp.completed_ranges.is_some());
        let mut completed: Vec<[u64; 2]> = if sparse {
            checkpoint
                .as_ref()
                .and_then(|cp| cp.completed_ranges.clone())
                .unwrap_or_default()
        } else if offset > 0 {
            vec![[0, offset]]
        } else {
            Vec::new()
        };
        let bounded = sparse
            || (self.parallel_enabled
                && allow_probe
                && !self.force_fresh
                && (checkpoint.is_none()
                    || self.options.min_multi_range_bytes
                        <= checkpoint.as_ref().map(|cp| cp.total).unwrap_or(0)));
        let (start, end) = if bounded {
            let first = match checkpoint.as_ref() {
                Some(cp) => missing_ranges(cp.total, &completed).into_iter().next(),
                None => Some((0, RANGE_BYTES)),
            };
            match first {
                Some((start, end)) => (Some(start), Some(end)),
                None => (checkpoint.as_ref().map(|cp| cp.total), None),
            }
        } else {
            (checkpoint.as_ref().map(|_| offset), None)
        };
        let etag_for_request = checkpoint
            .as_ref()
            .map(checkpoint_if_range)
            .unwrap_or_default();
        let semaphore_permit = if start.is_some() {
            acquire_range_slot(self.options.range_semaphore.as_ref(), &self.stop).await?
        } else {
            None
        };
        let (ranged_checkpoint, completed, total, initial_size, reservation, tracker_result) = {
            let _permit = semaphore_permit;
            let mut ranged_checkpoint: Option<DownloadCheckpoint> = None;
            let total: u64;
            let media = cancellable_future(
                &self.stop,
                self.media_request(start, end, &etag_for_request),
            )
            .await
            .ok_or(DownloadError::Cancelled)?
            .map_err(map_media_error)?;
            let response = media.response;
            let response_url = media.final_url;
            let status = response.status().as_u16();
            if status == 412 && bounded {
                return Err(DownloadError::RetrySingleStream(
                    "媒体服务拒绝了并行续传校验".to_owned(),
                ));
            }
            if !matches!(status, 200 | 206 | 416) {
                if status >= 400 {
                    return Err(DownloadError::HttpStatus(status));
                }
                let message = format!("意外的下载响应 HTTP {status}");
                return Err(if bounded {
                    DownloadError::RetrySingleStream(message)
                } else {
                    DownloadError::RangeMismatch(message)
                });
            }
            let response_meta = response_validators(response.headers());
            let resolved = fingerprint(&response_url);
            let same_entity = checkpoint.as_ref().is_some_and(|cp| {
                checkpoint_entity_relation(cp, &response_meta) == EntityRelation::Same
                    && (resolved == cp.response_fingerprint
                        || (renewed
                            && self.renewed_from.as_ref().is_some_and(|(_, old)| {
                                media_resource(old) == media_resource(&response_url)
                            })))
            });
            let stale = |message: String| DownloadError::StaleCheckpoint(message);
            let mismatch = |message: String| {
                if bounded {
                    DownloadError::RetrySingleStream(message)
                } else {
                    DownloadError::RangeMismatch(message)
                }
            };
            if status == 416 {
                let raw_header = header_str(response.headers(), "Content-Range").trim();
                let span_total = UNSATISFIED_RANGE_RE
                    .captures(raw_header)
                    .and_then(|captures| captures.get(1))
                    .and_then(|m| m.as_str().parse::<u64>().ok());
                if let Some(cp) = checkpoint.as_ref()
                    && same_entity
                    && span_total == Some(cp.total)
                    && completed == vec![[0, cp.total]]
                {
                    return Ok(ReceiveStep::Size(cp.total));
                }
                if let Some(cp) = checkpoint.as_ref()
                    && (!same_entity || span_total.is_some_and(|total_len| total_len != cp.total))
                {
                    return Err(stale(
                        "HTTP 416 表明断点对应的资源身份或版本已变化，放弃旧区间重新下载"
                            .to_owned(),
                    ));
                }
                return Err(mismatch("HTTP 416 无法确认断点对应同一完整文件".to_owned()));
            }
            if !identity_encoding(response.headers()) {
                return Err(mismatch(
                    "媒体响应经过内容编码，不能校验原始字节范围".to_owned(),
                ));
            }
            let expected: Option<u64>;
            let write_from: u64;
            if status == 200 {
                expected = content_length_header(response.headers());
                total = expected.unwrap_or(0);
                write_from = 0;
                if bounded {
                    self.parallel_enabled = false;
                }
            } else {
                let (from, write_end, range_total) = match response_range(response.headers()) {
                    Ok(value) => value,
                    Err(message) => return Err(mismatch(message)),
                };
                write_from = from;
                total = range_total;
                if let Some(cp) = checkpoint.as_ref() {
                    if !same_entity {
                        let detail = if checkpoint_entity_relation(cp, &response_meta)
                            != EntityRelation::Same
                        {
                            "HTTP 206 返回的校验标记与断点不一致，资源版本已变化"
                        } else {
                            "HTTP 206 返回的最终媒体地址与断点不一致，资源身份已变化"
                        };
                        return Err(stale(detail.to_owned()));
                    }
                    if total != cp.total {
                        return Err(stale(
                            "HTTP 206 返回的文件总长度与断点不一致，资源版本已变化".to_owned(),
                        ));
                    }
                }
                let endpoint_mismatch = start.is_none()
                    || write_from != start.unwrap_or(0)
                    || end.is_some_and(|end| write_end != end.min(total));
                if endpoint_mismatch {
                    return Err(mismatch(
                        "HTTP 206 返回的字节区间或校验标记与断点不符".to_owned(),
                    ));
                }
                let missing_usable_validator = response_meta.weak_etag
                    || response_meta.etag_rejected
                    || (response_meta.etag.is_empty() && response_meta.last_modified.is_empty());
                if write_end < total && missing_usable_validator {
                    return Err(mismatch(
                        "HTTP 206 缺少可用于续接的原文件校验标记".to_owned(),
                    ));
                }
                expected = Some(write_end - write_from);
                if sparse
                    || (bounded && write_end < total && total >= self.options.min_multi_range_bytes)
                {
                    ranged_checkpoint = Some(DownloadCheckpoint {
                        viewkey: self.options.viewkey.clone(),
                        quality: self.current_quality.clone(),
                        request_fingerprint: request_fingerprint.clone(),
                        response_fingerprint: resolved.clone(),
                        etag: response_meta.etag.clone(),
                        last_modified: response_meta.last_modified.clone(),
                        total,
                        completed_ranges: Some(completed.clone()),
                    });
                }
            }
            let saved = if ranged_checkpoint.is_some() {
                completed
                    .iter()
                    .map(|[left, right]| right.saturating_sub(*left))
                    .sum()
            } else {
                write_from
            };
            let reserve_bytes = if ranged_checkpoint.is_some() {
                total.saturating_sub(saved)
            } else {
                expected.unwrap_or(0)
            };
            let reservation = self.disk.reserve(reserve_bytes)?;
            let mode_wb = status == 200 || checkpoint.is_none();
            if mode_wb {
                self.fresh_part().await?;
            }
            let initial_checkpoint = if ranged_checkpoint.is_some() || mode_wb || renewed {
                let cp = match ranged_checkpoint.clone() {
                    Some(cp) => cp,
                    None => DownloadCheckpoint {
                        viewkey: self.options.viewkey.clone(),
                        quality: self.current_quality.clone(),
                        request_fingerprint: request_fingerprint.clone(),
                        response_fingerprint: resolved.clone(),
                        etag: response_meta.etag.clone(),
                        last_modified: response_meta.last_modified.clone(),
                        total,
                        completed_ranges: None,
                    },
                };
                Some((self.part.clone(), cp))
            } else {
                None
            };
            self.validated_response_url = response_url;
            let tracker_result = ProgressTracker::new(self.progress_callback(), saved, total);
            let sink = open_sink(self.part.clone(), write_from, mode_wb).await?;
            let received_result = stream_mp4_body(
                response,
                sink,
                expected,
                reservation.clone(),
                tracker_result.clone(),
                self.stop.clone(),
                RANGE_READ_BYTES,
                Duration::from_secs_f64(self.options.request_timeout.unwrap_or(300.0).max(1.0)),
                initial_checkpoint,
            )
            .await;
            let received = match received_result {
                Ok(received) => received,
                Err(DownloadError::RangeMismatch(message)) => {
                    return Err(mismatch(message));
                }
                Err(DownloadError::RetrySingleStream(message)) => {
                    return Err(if bounded {
                        DownloadError::RetrySingleStream(message)
                    } else {
                        DownloadError::RangeMismatch(message)
                    });
                }
                Err(error) => return Err(error),
            };
            let size = write_from.saturating_add(received);
            if let Some(cp) = ranged_checkpoint.as_mut() {
                add_completed_range(&mut completed, write_from, size);
                cp.completed_ranges = Some(completed.clone());
                save_checkpoint(self.part.clone(), cp.clone()).await?;
            }
            (
                ranged_checkpoint,
                completed,
                total,
                size,
                reservation,
                tracker_result,
            )
        };
        let final_size;
        if let Some(checkpoint) = ranged_checkpoint {
            self.receive_remaining_ranges(checkpoint, completed, reservation, tracker_result)
                .await?;
            final_size = total;
        } else {
            final_size = initial_size;
        }
        if total != 0 && final_size != total {
            if bounded && allow_probe {
                return Ok(ReceiveStep::NeedSequential);
            }
            return Err(DownloadError::Transport("ClientPayloadError"));
        }
        if self.options.on_progress.is_some() {
            self.report_progress(final_size, total, 0.0);
        }
        Ok(ReceiveStep::Size(final_size))
    }

    async fn receive(&mut self, mut allow_probe: bool) -> Result<u64, DownloadError> {
        loop {
            match self.receive_once(allow_probe).await? {
                ReceiveStep::Size(size) => return Ok(size),
                ReceiveStep::NeedSequential => {
                    allow_probe = false;
                }
            }
        }
    }

    async fn receive_with_fallback(&mut self) -> Result<u64, DownloadError> {
        match self.receive(true).await {
            Ok(size) => Ok(size),
            Err(DownloadError::RetrySingleStream(message)) => {
                self.emit(
                    "INFO",
                    &format!("{}: {message}，切换为单连接下载", self.options.title),
                );
                self.force_fresh = true;
                self.parallel_enabled = false;
                self.receive(false).await
            }
            Err(DownloadError::StaleCheckpoint(message)) => {
                self.emit("INFO", &format!("{}: {message}", self.options.title));
                self.force_fresh = true;
                self.parallel_enabled = false;
                self.receive(false).await
            }
            Err(error) => Err(error),
        }
    }
}

enum ReceiveStep {
    Size(u64),
    NeedSequential,
}

async fn range_worker_with_completed(
    config: RangeRequestConfig,
    requests: Arc<tokio::sync::Mutex<VecDeque<(u64, u64)>>>,
    completed: tokio::sync::mpsc::UnboundedSender<(u64, u64)>,
) -> Result<(), DownloadError> {
    let sink = open_sink(config.part.clone(), 0, false)
        .await
        .map_err(DownloadError::Io)?;
    loop {
        let next_range = {
            let mut queue = requests.lock().await;
            queue.pop_front()
        };
        let Some((start, end)) = next_range else {
            break;
        };
        let permit = acquire_range_slot(config.semaphore.as_ref(), &config.stop).await?;
        let if_range = checkpoint_if_range(&config.checkpoint);
        let request = media_request(
            &config.client,
            &config.url,
            &config.referer,
            &config.cookie_str,
            config.site.as_deref(),
            config.timeout,
            Some(start),
            Some(end),
            &if_range,
        );
        let media = cancellable_future(&config.stop, request)
            .await
            .ok_or(DownloadError::Cancelled)?
            .map_err(map_media_error)?;
        let response = media.response;
        let response_url = media.final_url;
        let status = response.status().as_u16();
        if !matches!(status, 200 | 206 | 412 | 416) {
            if status >= 400 {
                return Err(DownloadError::HttpStatus(status));
            }
            return Err(DownloadError::RangeMismatch(format!(
                "意外的下载响应 HTTP {status}"
            )));
        }
        let response_meta = response_validators(response.headers());
        let valid = status == 206
            && identity_encoding(response.headers())
            && checkpoint_entity_relation(&config.checkpoint, &response_meta)
                == EntityRelation::Same
            && fingerprint(&response_url) == config.checkpoint.response_fingerprint
            && response_range(response.headers())
                .is_ok_and(|range| range == (start, end, config.checkpoint.total));
        if !valid {
            return Err(DownloadError::RetrySingleStream(
                "并行下载的 HTTP 字节区间或校验标记已变化".to_owned(),
            ));
        }
        seek_sink(&sink, start).await.map_err(DownloadError::Io)?;
        match stream_mp4_body(
            response,
            sink.clone(),
            Some(end - start),
            config.guard.clone(),
            config.tracker.clone(),
            config.stop.clone(),
            RANGE_READ_BYTES,
            config.timeout,
            None,
        )
        .await
        {
            Ok(_) => {}
            Err(DownloadError::RangeMismatch(message)) => {
                return Err(DownloadError::RetrySingleStream(message));
            }
            Err(error) => return Err(error),
        }
        drop(permit);
        completed
            .send((start, end))
            .map_err(|_| DownloadError::Cancelled)?;
    }
    Ok(())
}

fn io_error_message(error: &std::io::Error) -> String {
    match error.raw_os_error() {
        Some(code) => std::io::Error::from_raw_os_error(code).to_string(),
        None => error.to_string(),
    }
}

/// Download an MP4 with single-stream resume or bounded multi-range parallelism.
pub async fn download_mp4_with_resume(options: Mp4DownloadOptions) -> DownloadOutcome {
    if !VIEWKEY_RE.is_match(&options.viewkey) {
        return DownloadOutcome::failure("缺少或无效的 viewkey");
    }
    let base_name = video_filename_base(&options.title, &options.viewkey);
    let default_part = options.temp_dir.join(format!("{base_name}.mp4.tmp"));
    let mut part = default_part.clone();
    if let Some(partial_path) = options.partial_path.as_ref() {
        let partial = partial_path.clone();
        let temp_dir = options.temp_dir.clone();
        let valid_partial = spawn_io(move || {
            let Ok(metadata) = std::fs::symlink_metadata(&partial) else {
                return Ok(false);
            };
            if metadata.file_type().is_symlink() || !metadata.file_type().is_file() {
                return Ok(false);
            }
            let name_ok = partial
                .file_name()
                .map(|name| name.to_string_lossy().ends_with(".mp4.tmp"))
                .unwrap_or(false);
            Ok(name_ok && is_within_directory(&partial, &temp_dir))
        })
        .await
        .unwrap_or(false);
        if valid_partial {
            part = partial_path.clone();
        }
    }
    let url = options.download_url.trim().to_owned();
    let referer = if !options.referer_url.trim().is_empty() {
        options.referer_url.trim().to_owned()
    } else if !options.page_url.trim().is_empty() {
        options.page_url.trim().to_owned()
    } else {
        "https://www.pornhub.com/".to_owned()
    };
    let mut current_quality = options.quality.trim().to_owned();
    let part_clone = part.clone();
    let initial_checkpoint = {
        let part_for_check = part_clone.clone();
        spawn_io(move || {
            let is_symlink = std::fs::symlink_metadata(&part_for_check)
                .map(|meta| meta.file_type().is_symlink())
                .unwrap_or(false);
            if is_symlink {
                return Ok(None);
            }
            Ok(read_download_checkpoint(&part_for_check))
        })
        .await
        .unwrap_or(None)
    };
    if current_quality.is_empty()
        && let Some(checkpoint) = initial_checkpoint.as_ref()
        && checkpoint.viewkey == options.viewkey
    {
        current_quality = checkpoint.quality.clone();
    }
    let disk = options
        .disk_budget
        .clone()
        .unwrap_or_else(|| DownloadDiskBudget::new(options.temp_dir.clone(), 0));
    let stop = options.cancel_event.clone().unwrap_or_else(|| {
        options
            .parse_ctx
            .as_ref()
            .map(|ctx| ctx.cancel_flag())
            .unwrap_or_default()
    });
    let client = match build_media_client(options.proxy_url.as_deref()) {
        Ok(client) => client,
        Err(error) => {
            return DownloadOutcome {
                success: false,
                quality: current_quality,
                download_url: url,
                error: format!("代理或下载参数无效: {}", error.message()),
                retryable: true,
                ..DownloadOutcome::default()
            };
        }
    };
    let connections = options.range_connections.clamp(1, 4);
    let site = options
        .parse_ctx
        .as_ref()
        .and_then(|ctx| ctx.site().map(str::to_owned));
    let mut ctx = Mp4DownloadContext {
        options,
        stop,
        client,
        part,
        default_part,
        base_name,
        url,
        referer,
        current_quality,
        disk,
        owned_parts: HashSet::new(),
        superseded_parts: HashSet::new(),
        force_fresh: false,
        parallel_enabled: connections > 1,
        validated_response_url: String::new(),
        renewed_from: None,
        connections,
        site,
        last_progress: Arc::new(Mutex::new(LastProgress::default())),
    };
    let attempts = ctx.options.max_attempts.max(1) as usize;
    let mut last_error = "下载失败".to_owned();
    let mut refreshed_for_gone = false;
    if ctx.stop.is_cancelled() {
        return ctx.incomplete("已取消", true, 0, false, true).await;
    }
    {
        let download_dir = ctx.options.download_dir.clone();
        let temp_dir = ctx.options.temp_dir.clone();
        if let Err(error) = spawn_io(move || {
            std::fs::create_dir_all(&download_dir)?;
            std::fs::create_dir_all(&temp_dir)?;
            Ok(())
        })
        .await
        {
            return ctx
                .incomplete(
                    format!("文件读写失败: {}", io_error_message(&error)),
                    false,
                    0,
                    false,
                    true,
                )
                .await;
        }
    }
    for attempt in 0..attempts {
        if ctx.stop.is_cancelled() {
            return ctx.incomplete("已取消", true, 0, false, true).await;
        }
        let should_download = if ctx.url.is_empty() {
            let stop_flag = ctx.stop.clone();
            match cancellable_future(&stop_flag, ctx.refresh_link()).await {
                None => return ctx.incomplete("已取消", true, 0, false, true).await,
                Some(false) => {
                    last_error = "无法解析视频直链".to_owned();
                    false
                }
                Some(true) => true,
            }
        } else {
            true
        };
        if should_download {
            match ctx.receive_with_fallback().await {
                Ok(size) => {
                    let valid = {
                        let part = ctx.part.clone();
                        let min_size = ctx.options.min_file_size_bytes;
                        spawn_io(move || Ok(is_valid_video_file(&part, min_size, Some(size)))).await
                    };
                    let valid = match valid {
                        Ok(valid) => valid,
                        Err(error) => {
                            return ctx
                                .incomplete(
                                    format!("文件读写失败: {}", io_error_message(&error)),
                                    false,
                                    0,
                                    false,
                                    true,
                                )
                                .await;
                        }
                    };
                    if valid {
                        if ctx.stop.is_cancelled() {
                            return ctx.incomplete("已取消", true, 0, false, true).await;
                        }
                        let final_path = {
                            let download_dir = ctx.options.download_dir.clone();
                            let base_name = ctx.base_name.clone();
                            let quality = ctx.current_quality.clone();
                            let replace_existing = ctx.options.replace_existing;
                            spawn_io(move || {
                                let mut final_path = download_dir.join(format!("{base_name}.mp4"));
                                if final_path.exists() && !replace_existing {
                                    let tag = normalized_quality(&quality);
                                    let stem = if tag.is_empty() {
                                        format!("{base_name}.download")
                                    } else {
                                        format!("{base_name}.{tag}p")
                                    };
                                    final_path = download_dir.join(format!("{stem}.mp4"));
                                    let mut suffix = 2u64;
                                    while final_path.exists() {
                                        final_path =
                                            download_dir.join(format!("{stem}.{suffix}.mp4"));
                                        suffix = suffix.saturating_add(1);
                                        if suffix == u64::MAX {
                                            break;
                                        }
                                    }
                                }
                                Ok(final_path)
                            })
                            .await
                        };
                        let final_path = match final_path {
                            Ok(path) => path,
                            Err(error) => {
                                return ctx
                                    .incomplete(
                                        format!("文件读写失败: {}", io_error_message(&error)),
                                        false,
                                        0,
                                        false,
                                        true,
                                    )
                                    .await;
                            }
                        };
                        let part = ctx.part.clone();
                        let final_for_rename = final_path.clone();
                        if let Err(error) =
                            spawn_io(move || std::fs::rename(&part, &final_for_rename)).await
                        {
                            return ctx
                                .incomplete(
                                    format!("文件读写失败: {}", io_error_message(&error)),
                                    false,
                                    0,
                                    false,
                                    true,
                                )
                                .await;
                        }
                        let stale_parts: Vec<PathBuf> = ctx
                            .owned_parts
                            .union(&ctx.superseded_parts)
                            .filter(|path| **path != ctx.part)
                            .cloned()
                            .collect();
                        let part_for_cleanup = ctx.part.clone();
                        let _ = spawn_io(move || {
                            remove_download_checkpoint(&part_for_cleanup);
                            for stale in stale_parts {
                                let _ = std::fs::remove_file(&stale);
                                remove_download_checkpoint(&stale);
                            }
                            Ok(())
                        })
                        .await;
                        return DownloadOutcome {
                            success: true,
                            cancelled: false,
                            local_path: Some(final_path),
                            temp_path: None,
                            file_size: size,
                            quality: ctx.current_quality.clone(),
                            download_url: ctx.url.clone(),
                            error: String::new(),
                            disk_wait_bytes: 0,
                            disk_wait: false,
                            retryable: true,
                        };
                    }
                    last_error = "文件未通过完整性校验（大小或 MP4 结构不完整）".to_owned();
                    if ctx.owned_parts.contains(&ctx.part) {
                        let part = ctx.part.clone();
                        let _ = spawn_io(move || {
                            let _ = std::fs::remove_file(&part);
                            remove_download_checkpoint(&part);
                            Ok(())
                        })
                        .await;
                    }
                    ctx.force_fresh = true;
                }
                Err(DownloadError::Cancelled) => {
                    return ctx.incomplete("已取消", true, 0, false, true).await;
                }
                Err(DownloadError::RangeMismatch(message)) => {
                    last_error = message;
                    ctx.force_fresh = true;
                }
                Err(DownloadError::RetrySingleStream(message)) => {
                    last_error = message;
                    ctx.force_fresh = true;
                }
                Err(DownloadError::StaleCheckpoint(message)) => {
                    last_error = message;
                    ctx.force_fresh = true;
                }
                Err(DownloadError::HttpStatus(status)) => {
                    last_error = format!("HTTP {status}");
                    if matches!(status, 404 | 410) {
                        if refreshed_for_gone {
                            return ctx
                                .incomplete(
                                    format!("源站媒体文件已失效 (HTTP {status})"),
                                    false,
                                    0,
                                    false,
                                    false,
                                )
                                .await;
                        }
                        if attempt + 1 < attempts {
                            ctx.emit(
                                "INFO",
                                &format!(
                                    "{}: 媒体源返回 HTTP {status}，重新解析直链确认",
                                    ctx.options.title
                                ),
                            );
                            let stop_flag = ctx.stop.clone();
                            match cancellable_future(&stop_flag, ctx.refresh_link()).await {
                                None => {
                                    return ctx.incomplete("已取消", true, 0, false, true).await;
                                }
                                Some(true) => refreshed_for_gone = true,
                                Some(false) => {
                                    return ctx
                                        .incomplete(
                                            format!("源站媒体文件已失效 (HTTP {status})"),
                                            false,
                                            0,
                                            false,
                                            false,
                                        )
                                        .await;
                                }
                            }
                        }
                    } else if attempt + 1 < attempts && EXPIRED_MEDIA_CODES.contains(&status) {
                        ctx.emit(
                            "INFO",
                            &format!("{}: 直链疑似过期，重新解析直链", ctx.options.title),
                        );
                        let stop_flag = ctx.stop.clone();
                        if cancellable_future(&stop_flag, ctx.refresh_link())
                            .await
                            .is_none()
                        {
                            return ctx.incomplete("已取消", true, 0, false, true).await;
                        }
                    }
                }
                Err(DownloadError::Policy(message)) | Err(DownloadError::Value(message)) => {
                    last_error = format!("代理或下载参数无效: {message}");
                }
                Err(DownloadError::Transport(name)) => {
                    last_error = format!("下载连接中断: {name}");
                }
                Err(DownloadError::Io(error)) => {
                    return ctx
                        .incomplete(
                            format!("文件读写失败: {}", io_error_message(&error)),
                            false,
                            0,
                            false,
                            true,
                        )
                        .await;
                }
                Err(DownloadError::Disk(error)) => {
                    return ctx
                        .incomplete(&error.message, false, error.required_bytes, true, true)
                        .await;
                }
            }
        }
        if attempt + 1 < attempts {
            let (had_speed, downloaded, total) = {
                let state = ctx
                    .last_progress
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                (state.speed > 0.0, state.downloaded, state.total)
            };
            if ctx.options.on_progress.is_some() && had_speed {
                ctx.report_progress(downloaded, total, 0.0);
            }
            ctx.emit(
                "WARNING",
                &format!("{}: {last_error}，准备重试", ctx.options.title),
            );
            let delay = (ctx.options.retry_delay_base * 2f64.powi(attempt as i32))
                .min(ctx.options.retry_delay_max);
            if !cancellable_sleep(&ctx.stop, delay).await {
                return ctx.incomplete("已取消", true, 0, false, true).await;
            }
        }
    }
    ctx.incomplete(last_error, false, 0, false, true).await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn checkpoint_roundtrip_and_validation() {
        let dir = std::env::temp_dir().join(format!(
            "phdl-dl-test-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_nanos())
                .unwrap_or(0)
        ));
        std::fs::create_dir_all(&dir).expect("create temp dir");
        let part = dir.join("clip.mp4.tmp");
        let checkpoint = DownloadCheckpoint {
            viewkey: "vk".to_owned(),
            quality: "720p".to_owned(),
            request_fingerprint: fingerprint("https://cdn.example/a.mp4"),
            response_fingerprint: fingerprint("https://cdn.example/a.mp4"),
            etag: "\"v1\"".to_owned(),
            last_modified: "Tue, 22 Dec 2026 08:00:00 GMT".to_owned(),
            total: 100,
            completed_ranges: Some(vec![[0, 20], [60, 100]]),
        };
        write_checkpoint(&part, &checkpoint).expect("write checkpoint");
        assert_eq!(read_download_checkpoint(&part), Some(checkpoint));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn media_resource_drops_signed_query_keys() {
        let a = media_resource("https://cdn.example/v.mp4?token=old&track=1");
        let b = media_resource("https://cdn.example/v.mp4?track=1&sig=new");
        assert_eq!(a, b);
        assert_ne!(a, media_resource("https://cdn.example/v.mp4?track=2"));
    }

    #[test]
    fn ranges_merge_and_missing_ranges_cover_holes() {
        let mut ranges: Vec<[u64; 2]> = vec![[0, 10]];
        add_completed_range(&mut ranges, 5, 20);
        assert_eq!(ranges, vec![[0, 20]]);
        let missing = missing_ranges(10 * RANGE_BYTES, &[[2 * RANGE_BYTES, 3 * RANGE_BYTES]]);
        assert_eq!(
            missing,
            vec![
                (0, RANGE_BYTES),
                (RANGE_BYTES, 2 * RANGE_BYTES),
                (3 * RANGE_BYTES, 4 * RANGE_BYTES),
                (4 * RANGE_BYTES, 5 * RANGE_BYTES),
                (5 * RANGE_BYTES, 6 * RANGE_BYTES),
                (6 * RANGE_BYTES, 7 * RANGE_BYTES),
                (7 * RANGE_BYTES, 8 * RANGE_BYTES),
                (8 * RANGE_BYTES, 9 * RANGE_BYTES),
                (9 * RANGE_BYTES, 10 * RANGE_BYTES),
            ]
        );
    }
}
