//! Repository layer for Targets, Videos, Jobs, JobItems, and Settings.
//!
//! This is a semantic port of `backend/app/db/repo.py`.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use chrono::{DateTime, Duration, Local, NaiveDate, NaiveDateTime, SecondsFormat, TimeZone, Utc};
use regex::Regex;
use serde_json::Value;
use std::sync::LazyLock;

use crate::config::RuntimeSettings;
use crate::db::pool::{Database, Row};
use crate::parsers::urls::is_site_url;
use crate::redaction::redact_diagnostic;
use crate::urlsplit::{quote, quote_plus};

pub mod jobs;
pub mod settings;
pub mod targets;
pub mod videos;

pub use jobs::JobItemInput;
pub use targets::TargetUpsert;
pub use videos::{
    BaselineCandidateQuery, BaselineMetadataUpdate, VideoMetadataUpdate, VideoQuery, VideoUpsert,
};

pub(crate) static PH_LEGACY_VIEWKEY_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^xh_([0-9]+)$").expect("xhamster legacy viewkey regex"));

#[derive(Debug, Default, Clone)]
pub(crate) struct DiagnosticState {
    pub current: Vec<String>,
    pub previous: Vec<String>,
}

impl DiagnosticState {
    pub(crate) fn combined(&self) -> Vec<String> {
        let mut values = self.current.clone();
        values.extend(self.previous.iter().cloned());
        values
    }
}

pub(crate) type DiagnosticHandle = Arc<Mutex<DiagnosticState>>;
pub(crate) type DisplayMapCache = Option<(u64, HashMap<(String, String), String>)>;
pub(crate) type StatsCacheEntry = (u64, String, Row);

pub(crate) fn redact_with_diag(diag: &DiagnosticHandle, text: &str) -> String {
    let state = diag.lock().unwrap_or_else(|e| e.into_inner());
    redact_diagnostic(text, &state.combined())
}

impl From<&Database> for Database {
    fn from(value: &Database) -> Self {
        value.clone()
    }
}

impl From<Arc<Database>> for Database {
    fn from(value: Arc<Database>) -> Self {
        (*value).clone()
    }
}

/// Repository facade over a shared `Database`.
#[derive(Clone)]
pub struct Repository {
    pub db: Database,
    pub(crate) rclone_bin: String,
    pub(crate) diagnostic: DiagnosticHandle,
    pub(crate) display_map_cache: Arc<Mutex<DisplayMapCache>>,
    pub(crate) facets_cache: Arc<Mutex<HashMap<String, (u64, Value)>>>,
    pub(crate) stats_cache: Arc<Mutex<HashMap<String, StatsCacheEntry>>>,
    pub(crate) target_counts_cache: Arc<Mutex<Option<(u64, TargetVideoCounts)>>>,
}

#[derive(Debug, Clone, Default)]
pub(crate) struct Counts {
    pub total: i64,
    pub saved: i64,
    pub baseline: i64,
}

impl Counts {
    pub(crate) fn add(&mut self, total: i64, saved: i64, baseline: i64) {
        self.total += total;
        self.saved += saved;
        self.baseline += baseline;
    }
}

pub(crate) type CountByPair = HashMap<(String, String, String), Counts>;
pub(crate) type CountByUploader = HashMap<(String, String), Counts>;

#[derive(Debug, Clone, Default)]
pub(crate) struct TargetVideoCounts {
    pub by_pair: CountByPair,
    pub by_uploader: CountByUploader,
    pub by_liked_site: HashMap<String, Counts>,
    pub xh_favorites: Counts,
}

impl Repository {
    pub fn new(db: impl Into<Database>) -> Self {
        Self::with_rclone_bin(db, "rclone")
    }

    pub fn with_rclone_bin(db: impl Into<Database>, rclone_bin: impl Into<String>) -> Self {
        let bin = rclone_bin.into().trim().to_owned();
        Self {
            db: db.into(),
            rclone_bin: if bin.is_empty() {
                "rclone".to_owned()
            } else {
                bin
            },
            diagnostic: Arc::new(Mutex::new(DiagnosticState::default())),
            display_map_cache: Arc::new(Mutex::new(None)),
            facets_cache: Arc::new(Mutex::new(HashMap::new())),
            stats_cache: Arc::new(Mutex::new(HashMap::new())),
            target_counts_cache: Arc::new(Mutex::new(None)),
        }
    }

    pub fn redact_diagnostic(&self, message: &str) -> String {
        redact_with_diag(&self.diagnostic, message)
    }

    pub(crate) fn remember_settings(&self, settings: RuntimeSettings) -> RuntimeSettings {
        let values = settings.diagnostic_secrets();
        let mut state = self
            .diagnostic
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if values != state.current {
            state.previous = std::mem::take(&mut state.current);
            state.current = values;
        }
        settings
    }

    pub fn diagnostic_secrets(&self) -> Vec<String> {
        let state = self
            .diagnostic
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        state.combined()
    }
}

/// Normalize a site key: only `xhamster`/`xh` map to xHamster; everything else
/// is PornHub.
pub fn normalize_site(site: &str) -> String {
    let value = site.trim().to_lowercase();
    if value == "xhamster" || value == "xh" {
        "xhamster".to_owned()
    } else {
        "pornhub".to_owned()
    }
}

pub fn normalize_site_opt(site: Option<&str>) -> String {
    normalize_site(site.unwrap_or("pornhub"))
}

/// Detect a site from a URL, defaulting to PornHub.
pub fn detect_site_from_url(url: &str) -> String {
    let cleaned = url.trim();
    if !cleaned.is_empty() && is_site_url(cleaned, "xhamster", true) {
        "xhamster".to_owned()
    } else {
        "pornhub".to_owned()
    }
}

pub(crate) fn infer_site_from_url(url: &str) -> String {
    let low = url.trim().to_lowercase();
    if !low.is_empty() && is_site_url(&low, "xhamster", true) {
        "xhamster".to_owned()
    } else {
        String::new()
    }
}

/// UTC timestamp formatted like Python's `isoformat(timespec="seconds")`.
pub fn utc_now_iso() -> String {
    Utc::now().to_rfc3339_opts(SecondsFormat::Secs, false)
}

pub fn utc_now_iso_at(now: DateTime<Utc>) -> String {
    now.to_rfc3339_opts(SecondsFormat::Secs, false)
}

pub fn local_day_start_utc() -> DateTime<Utc> {
    local_day_start_utc_at(Local::now())
}

pub fn local_day_start_utc_at(now: DateTime<Local>) -> DateTime<Utc> {
    let naive = now.date_naive().and_time(chrono::NaiveTime::MIN);
    let local_midnight = match Local.from_local_datetime(&naive) {
        chrono::LocalResult::Single(dt) => dt,
        chrono::LocalResult::Ambiguous(first, _) => first,
        chrono::LocalResult::None => now,
    };
    local_midnight.with_timezone(&Utc)
}

pub fn local_today_date() -> String {
    Local::now().date_naive().format("%Y-%m-%d").to_string()
}

pub fn local_date_days_ago(days: i64) -> String {
    (Local::now().date_naive() - Duration::days(days))
        .format("%Y-%m-%d")
        .to_string()
}

pub(crate) fn parse_iso_utc(raw: Option<&str>) -> Option<DateTime<Utc>> {
    let raw = raw?.trim();
    if raw.is_empty() {
        return None;
    }
    let normalized = if let Some(prefix) = raw.strip_suffix('Z') {
        format!("{prefix}+00:00")
    } else {
        raw.to_owned()
    };
    if let Ok(dt) = DateTime::parse_from_rfc3339(&normalized) {
        return Some(dt.with_timezone(&Utc));
    }
    for format in ["%Y-%m-%dT%H:%M:%S%.f%z", "%Y-%m-%d %H:%M:%S%.f%z"] {
        if let Ok(dt) = DateTime::parse_from_str(&normalized, format) {
            return Some(dt.with_timezone(&Utc));
        }
    }
    for format in [
        "%Y-%m-%dT%H:%M:%S%.f",
        "%Y-%m-%d %H:%M:%S%.f",
        "%Y-%m-%dT%H:%M",
        "%Y-%m-%d %H:%M",
    ] {
        if let Ok(naive) = NaiveDateTime::parse_from_str(raw, format) {
            return Some(Utc.from_utc_datetime(&naive));
        }
    }
    if let Ok(date) = NaiveDate::parse_from_str(raw, "%Y-%m-%d")
        && let Some(naive) = date.and_hms_opt(0, 0, 0)
    {
        return Some(Utc.from_utc_datetime(&naive));
    }
    None
}

pub fn video_page_for_total(page: i64, page_size: i64, total: i64) -> i64 {
    if total > 0 && page_size > 0 {
        page.min((total + page_size - 1) / page_size)
    } else {
        page
    }
}

/// Equivalent of `backend/app/parsers/video.py::build_video_page_url`.
pub fn build_video_page_url(site: &str, viewkey: &str) -> String {
    if site == "xhamster" {
        let slug = if let Some(captures) = PH_LEGACY_VIEWKEY_RE.captures(viewkey) {
            format!("video-{}", &captures[1])
        } else {
            quote(viewkey)
        };
        format!("https://xhamster.com/videos/{slug}")
    } else {
        let query = format!("viewkey={}", quote_plus(viewkey));
        format!("https://www.pornhub.com/view_video.php?{query}")
    }
}

pub(crate) fn parse_job_params(raw: Option<&str>) -> Row {
    let Some(text) = raw else {
        return Row::new();
    };
    match serde_json::from_str::<Value>(text) {
        Ok(Value::Object(map)) => map,
        _ => Row::new(),
    }
}

pub fn job_scan_incomplete(job: &Row) -> bool {
    let kind = row_str(job, "kind");
    let status = row_str(job, "status");
    let resume_mode = job
        .get("params")
        .and_then(Value::as_object)
        .and_then(|params| params.get("resume_mode"))
        .and_then(Value::as_str);
    status == "scanning"
        && matches!(
            kind.as_str(),
            "manual_target"
                | "manual_urls"
                | "auto_update"
                | "check_updates"
                | "baseline_sync"
                | "resume_temp"
        )
        && resume_mode != Some("items")
}

pub fn job_uses_item_counts(job: &Row) -> bool {
    let kind = row_str(job, "kind");
    if matches!(kind.as_str(), "baseline_sync" | "check_updates") {
        return false;
    }
    let export_only = job
        .get("params")
        .and_then(Value::as_object)
        .and_then(|params| params.get("export_only"))
        .map(json_truthy)
        .unwrap_or(false);
    !export_only
}

pub(crate) fn row_str(row: &Row, key: &str) -> String {
    row.get(key).map(json_string_value).unwrap_or_default()
}

pub(crate) fn json_string_value(value: &Value) -> String {
    match value {
        Value::Null => String::new(),
        Value::String(text) => text.clone(),
        Value::Bool(value) => value.to_string(),
        Value::Number(number) => number.to_string(),
        other => other.to_string(),
    }
}

/// Python `str(value or "")`-style conversion for loosely typed fields.
pub(crate) fn json_str_or_empty(value: &Value) -> String {
    if !json_truthy(value) {
        return String::new();
    }
    match value {
        Value::String(text) => text.clone(),
        Value::Bool(true) => "True".to_owned(),
        Value::Number(number) => number.to_string(),
        other => other.to_string(),
    }
}

pub(crate) fn json_to_i64(value: Option<&Value>) -> i64 {
    let Some(value) = value else {
        return 0;
    };
    match value {
        Value::Number(number) => {
            if let Some(value) = number.as_i64() {
                value
            } else if let Some(value) = number.as_u64() {
                value as i64
            } else {
                number.as_f64().map(|v| v as i64).unwrap_or(0)
            }
        }
        Value::String(text) => text.trim().parse::<i64>().unwrap_or(0),
        Value::Bool(value) => i64::from(*value),
        _ => 0,
    }
}

pub(crate) fn json_to_i64_loose(value: &Value) -> Option<i64> {
    match value {
        Value::Null => None,
        Value::Bool(value) => Some(i64::from(*value)),
        Value::Number(number) => {
            if let Some(value) = number.as_i64() {
                Some(value)
            } else if let Some(value) = number.as_f64() {
                if value.is_finite() {
                    Some(value as i64)
                } else {
                    None
                }
            } else {
                None
            }
        }
        Value::String(text) => text.trim().parse::<i64>().ok(),
        _ => None,
    }
}

pub(crate) fn json_truthy(value: &Value) -> bool {
    match value {
        Value::Null => false,
        Value::Bool(value) => *value,
        Value::Number(number) => number.as_f64().map(|v| v != 0.0).unwrap_or(false),
        Value::String(text) => !text.is_empty(),
        Value::Array(values) => !values.is_empty(),
        Value::Object(values) => !values.is_empty(),
    }
}

pub(crate) fn json_i64_field(row: &Row, key: &str) -> i64 {
    row.get(key)
        .map(|value| json_to_i64(Some(value)))
        .unwrap_or(0)
}

pub(crate) fn json_str_field(row: &Row, key: &str) -> String {
    row.get(key).map(json_str_or_empty).unwrap_or_default()
}

pub(crate) fn python_str_value(value: &Value) -> String {
    match value {
        Value::Null => "None".to_owned(),
        Value::Bool(true) => "True".to_owned(),
        Value::Bool(false) => "False".to_owned(),
        Value::String(text) => text.clone(),
        Value::Number(number) => number.to_string(),
        other => other.to_string(),
    }
}

pub(crate) fn iso_today_utc_start_for_activity_cutoff() -> String {
    (local_day_start_utc() - Duration::days(7)).to_rfc3339_opts(SecondsFormat::Secs, false)
}
