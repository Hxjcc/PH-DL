//! Copy batches with rclone and verify remote contents before local cleanup.
//!
//! Semantic port of `backend/app/services/uploader.py`.

use std::collections::{HashMap, HashSet, VecDeque};
use std::future::Future;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::{Arc, LazyLock, Mutex};
use std::time::{Duration, Instant};

use md5::Md5;
use regex::Regex;
use serde::Serialize;
use serde_json::{Map, Value};
use sha1::Sha1;
use sha2::{Digest, Sha256};
use thiserror::Error;
use tokio::sync::{Notify, Semaphore};

use crate::config::RuntimeSettings;
use crate::parsers::client::CancelFlag;
pub use crate::services::file_ops::{FileSnapshot, delete_verified_source, file_snapshot};
use crate::services::filename::{is_valid_video_file, normalize_remote_path_key};
use crate::services::rclone_flags::{is_rclone_value_flag, parse_safe_rclone_extra_flags};
use crate::services::subprocesses::{ProcessOptions, run_bounded_process};

const MIB: u64 = 1024 * 1024;
const UPLOAD_SPEED_WINDOW_SECONDS: f64 = 8.0;
const UPLOAD_SPEED_MIN_SPAN_SECONDS: f64 = 4.0;
pub const UPLOAD_BUFFER_BUDGET: u64 = 256 * MIB;
const UPLOAD_BUFFER_BUDGET_MIN: u64 = 64 * MIB;
const UPLOAD_BUFFER_BUDGET_MAX: u64 = 4096 * MIB;
const CGROUP_UNLIMITED_THRESHOLD: u64 = 1 << 60;
const CHUNK_SIZE_DEFAULTS: [(&str, &str); 6] = [
    ("pikpak", "5Mi"),
    ("drive", "8Mi"),
    ("s3", "5Mi"),
    ("onedrive", "10Mi"),
    ("dropbox", "48Mi"),
    ("sftp", "32Ki"),
];
const CHUNK_CONCURRENCY_DEFAULTS: [(&str, i64); 3] = [("pikpak", 4), ("s3", 4), ("sftp", 64)];
const REMOTE_BUFFER_KEYS: [&str; 4] = [
    "chunk_size",
    "upload_concurrency",
    "concurrency",
    "max_upload_parts",
];
const RCLONE_INLINE_HASH_BACKENDS: [&str; 3] = ["drive", "onedrive", "dropbox"];
const GENERIC_RCLONE_EXACT: [&str; 2] = [
    "fatal error received - not attempting retries",
    "not attempting retries",
];
const GENERIC_RCLONE_PREFIXES: [&str; 2] =
    ["fatal error received", "cancelling sync due to fatal error"];
const TRUTHY_ENV_VALUES: [&str; 5] = ["1", "true", "yes", "on", "t"];

static NUMERIC_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"\A[0-9]+(?:\.[0-9]+)?\z").expect("numeric override regex"));
static RCLONE_SIZE_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?i)\A([0-9]+(?:\.[0-9]+)?)([kmgtpe](?:i?b|i)?|b)?\z").expect("rclone size regex")
});
static MEMINFO_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"(?im)^MemTotal:\s+(\d+)\s*kB\b").expect("meminfo regex"));
static REMOTE_NAME_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"\A[\w.][\w. -]*\z").expect("remote name regex"));

pub type UploadProgressCallback = Arc<dyn Fn(&str, u64, u64, f64, &str) + Send + Sync>;
pub type UploadVerifiedFuture = Pin<Box<dyn Future<Output = ()> + Send>>;
pub type UploadVerifiedCallback =
    Arc<dyn Fn(&str, FileSnapshot, &str, &str) -> UploadVerifiedFuture + Send + Sync>;
pub type RcloneStderrCallback = Arc<dyn Fn(&str) + Send + Sync>;
pub type RcloneStdoutConsumer = Box<dyn FnMut(&[u8]) -> Result<(), String> + Send>;

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct RcloneRemote {
    pub name: String,
    #[serde(rename = "type")]
    pub remote_type: String,
}

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct RcloneTestItem {
    pub remote: String,
    #[serde(rename = "type")]
    pub remote_type: String,
    pub ok: bool,
    pub message: String,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct UploadBatchResult {
    pub uploaded_viewkeys: Vec<String>,
    pub failed_viewkeys: Vec<String>,
    pub remote_dir: String,
    pub error: String,
    pub fatal_limit_error: String,
    pub verified_sources: HashMap<String, FileSnapshot>,
    pub remote_paths: HashMap<String, String>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RemoteVerification {
    pub ok: bool,
    pub reason: String,
    pub size_only: bool,
    pub hash_mismatch: bool,
}

#[derive(Debug, Error, PartialEq, Eq)]
pub enum HashError {
    #[error("已取消")]
    Cancelled,
    #[error("{0}")]
    Io(String),
    #[error("unsupported hash algorithm")]
    Unsupported,
}

fn parse_cgroup_memory_file(path: &Path) -> Option<u64> {
    let text = std::fs::read_to_string(path).ok()?;
    let trimmed = text.trim();
    if trimmed.is_empty() || trimmed.eq_ignore_ascii_case("max") {
        return None;
    }
    let value = trimmed.parse::<u64>().ok()?;
    if value > 0 && value < CGROUP_UNLIMITED_THRESHOLD {
        Some(value)
    } else {
        None
    }
}

fn normalize_lexical_path(path: &Path) -> PathBuf {
    let mut result = PathBuf::new();
    for component in path.components() {
        match component {
            std::path::Component::CurDir => {}
            std::path::Component::ParentDir => {
                result.pop();
            }
            other => result.push(other.as_os_str()),
        }
    }
    result
}

fn collect_cgroup_ancestor_limits(base: &Path, rel_path: &str, filename: &str) -> Vec<u64> {
    let mut limits = Vec::new();
    let resolved_base = std::fs::canonicalize(base).unwrap_or_else(|_| base.to_path_buf());
    let rel_clean = rel_path.trim_start_matches('/');
    let raw_current = if rel_clean.is_empty() {
        resolved_base.clone()
    } else {
        resolved_base.join(rel_clean)
    };
    let mut current = std::fs::canonicalize(&raw_current)
        .unwrap_or_else(|_| normalize_lexical_path(&raw_current));
    if !current.starts_with(&resolved_base) {
        return limits;
    }
    for _ in 0..32 {
        if let Some(value) = parse_cgroup_memory_file(&current.join(filename)) {
            limits.push(value);
        }
        if current == resolved_base {
            break;
        }
        let Some(parent) = current.parent() else {
            break;
        };
        if parent == current {
            break;
        }
        current = parent.to_path_buf();
    }
    limits
}

pub fn read_cgroup_memory_limit_bytes(proc_cgroup: &Path, cgroup_root: &Path) -> Option<u64> {
    let mut limits = Vec::new();
    if let Some(value) = parse_cgroup_memory_file(&cgroup_root.join("memory.max")) {
        limits.push(value);
    }
    let v1_base = cgroup_root.join("memory");
    if let Some(value) = parse_cgroup_memory_file(&v1_base.join("memory.limit_in_bytes")) {
        limits.push(value);
    }
    let cgroup_text = std::fs::read_to_string(proc_cgroup).unwrap_or_default();
    for line in cgroup_text.lines() {
        let parts: Vec<&str> = line.splitn(3, ':').collect();
        if parts.len() != 3 {
            continue;
        }
        let hierarchy_id = parts[0];
        let controllers = parts[1];
        let rel_path = parts[2];
        if hierarchy_id == "0" && controllers.is_empty() {
            limits.extend(collect_cgroup_ancestor_limits(
                cgroup_root,
                rel_path,
                "memory.max",
            ));
        } else if controllers.split(',').any(|value| value == "memory") {
            limits.extend(collect_cgroup_ancestor_limits(
                &v1_base,
                rel_path,
                "memory.limit_in_bytes",
            ));
        }
    }
    limits.into_iter().min()
}

pub fn read_host_memory_bytes(proc_meminfo: &Path) -> Option<u64> {
    let text = std::fs::read_to_string(proc_meminfo).unwrap_or_default();
    if let Some(captures) = MEMINFO_RE.captures(&text)
        && let Some(raw) = captures.get(1)
        && let Ok(kb) = raw.as_str().parse::<u64>()
    {
        let total = kb.saturating_mul(1024);
        if total > 0 {
            return Some(total);
        }
    }
    #[cfg(unix)]
    {
        // SAFETY: sysconf queries are side-effect free and safe to call.
        let page_size = unsafe { libc::sysconf(libc::_SC_PAGESIZE) };
        let phys_pages = unsafe { libc::sysconf(libc::_SC_PHYS_PAGES) };
        if page_size > 0 && phys_pages > 0 {
            let total = (page_size as u64).saturating_mul(phys_pages as u64);
            if total > 0 {
                return Some(total);
            }
        }
    }
    None
}

/// Return effective container or host memory in bytes, honoring cgroup limits.
pub fn detect_available_memory_bytes() -> Option<u64> {
    let host_bytes = read_host_memory_bytes(Path::new("/proc/meminfo"));
    let cgroup_bytes =
        read_cgroup_memory_limit_bytes(Path::new("/proc/self/cgroup"), Path::new("/sys/fs/cgroup"));
    let candidates: Vec<u64> = [host_bytes, cgroup_bytes]
        .into_iter()
        .flatten()
        .filter(|value| *value > 0)
        .collect();
    candidates.into_iter().min()
}

fn rclone_size_bytes(value: &str, default: u64) -> u64 {
    if value.eq_ignore_ascii_case("off") {
        return 0;
    }
    let Some(captures) = RCLONE_SIZE_RE.captures(value) else {
        return default;
    };
    let Some(number) = captures.get(1).map(|m| m.as_str()) else {
        return default;
    };
    if number.len() > 20 {
        return default;
    }
    let suffix = captures.get(2).map(|m| m.as_str()).unwrap_or("k");
    let first = suffix
        .chars()
        .next()
        .map(|ch| ch.to_ascii_lowercase())
        .unwrap_or('k');
    let Some(power) = "bkmgtpe".find(first) else {
        return default;
    };
    let Ok(parsed) = number.parse::<f64>() else {
        return default;
    };
    let base = 1024u128.pow(power as u32);
    let value_u128 = (parsed * base as f64) as u128;
    value_u128.min(i64::MAX as u128) as u64
}

pub fn parse_upload_buffer_budget_override(raw: Option<&str>) -> Option<u64> {
    let text = raw.unwrap_or("").trim();
    if text.is_empty()
        || matches!(
            text.to_ascii_lowercase().as_str(),
            "auto" | "0" | "off" | "none"
        )
    {
        return None;
    }
    let parsed = if NUMERIC_RE.is_match(text) {
        if text.len() > 20 {
            return None;
        }
        let Ok(number) = text.parse::<f64>() else {
            return None;
        };
        (number * MIB as f64) as u64
    } else {
        rclone_size_bytes(text, 0)
    };
    if parsed == 0 {
        return None;
    }
    Some(parsed.clamp(UPLOAD_BUFFER_BUDGET_MIN, UPLOAD_BUFFER_BUDGET_MAX))
}

pub fn resolve_upload_buffer_budget(
    override_value: Option<&str>,
    memory_bytes: Option<u64>,
) -> u64 {
    let raw = match override_value {
        Some(value) if !value.trim().is_empty() => value.trim().to_owned(),
        _ => std::env::var("PHDL_UPLOAD_BUFFER_BUDGET_MB").unwrap_or_default(),
    };
    if let Some(forced) = parse_upload_buffer_budget_override(Some(&raw)) {
        return forced;
    }
    let mem = memory_bytes.unwrap_or_else(|| detect_available_memory_bytes().unwrap_or(0));
    if mem < 1_879_048_192 {
        UPLOAD_BUFFER_BUDGET
    } else if mem < 3_489_660_928 {
        384 * MIB
    } else if mem < 5_368_709_120 {
        512 * MIB
    } else if mem < 7_516_192_768 {
        768 * MIB
    } else {
        1024 * MIB
    }
}

fn positive_float(value: Option<&Value>) -> f64 {
    match value {
        Some(Value::Number(number)) => number.as_f64().filter(|value| *value > 0.0).unwrap_or(0.0),
        _ => 0.0,
    }
}

fn value_as_f64(value: Option<&Value>) -> Option<f64> {
    match value {
        Some(Value::Number(number)) => {
            if number.is_i64() || number.is_u64() || number.is_f64() {
                number.as_f64()
            } else {
                None
            }
        }
        _ => None,
    }
}

#[derive(Clone)]
struct UploadSessionCacheInner {
    remote_types: Arc<Mutex<HashMap<String, Option<String>>>>,
    created_remote_dirs: Arc<Mutex<HashSet<String>>>,
    remote_buffer_options: Arc<Mutex<HashMap<String, HashMap<String, String>>>>,
    budget: Arc<Mutex<Option<UploadBudget>>>,
    hash_sem: Arc<Mutex<Option<Arc<Semaphore>>>>,
    cancel_event: Option<CancelFlag>,
    remote_type_flights: Arc<SingleFlight<Option<String>>>,
    buffer_option_flights: Arc<SingleFlight<HashMap<String, String>>>,
    mkdir_flights: Arc<SingleFlight<(i32, String, String)>>,
}

#[derive(Clone)]
pub struct UploadSessionCache {
    inner: Arc<UploadSessionCacheInner>,
}

impl Default for UploadSessionCache {
    fn default() -> Self {
        Self::new()
    }
}

struct FlightSlot<T: Clone> {
    state: Mutex<Option<T>>,
    notify: Notify,
}

struct SingleFlight<T: Clone + Send + 'static> {
    slots: Mutex<HashMap<String, Arc<FlightSlot<T>>>>,
}

impl<T: Clone + Send + 'static> SingleFlight<T> {
    fn new() -> Self {
        Self {
            slots: Mutex::new(HashMap::new()),
        }
    }

    async fn run<F>(
        &self,
        key: &str,
        stop: Option<CancelFlag>,
        start: F,
    ) -> Result<T, UploadBudgetError>
    where
        F: FnOnce() -> Pin<Box<dyn Future<Output = T> + Send>> + Send + 'static,
    {
        let slot = {
            let mut slots = self
                .slots
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            if let Some(slot) = slots.get(key) {
                slot.clone()
            } else {
                let slot = Arc::new(FlightSlot {
                    state: Mutex::new(None),
                    notify: Notify::new(),
                });
                slots.insert(key.to_owned(), slot.clone());
                let task_slot = slot.clone();
                let future = start();
                tokio::spawn(async move {
                    let value = future.await;
                    *task_slot
                        .state
                        .lock()
                        .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(value);
                    task_slot.notify.notify_waiters();
                });
                slot
            }
        };
        loop {
            if stop.as_ref().is_some_and(|flag| flag.is_cancelled()) {
                return Err(UploadBudgetError::Cancelled);
            }
            let notified = slot.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if let Some(value) = slot
                .state
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .clone()
            {
                return Ok(value);
            }
            match stop.as_ref() {
                None => notified.await,
                Some(flag) => {
                    tokio::select! {
                        _ = &mut notified => {},
                        _ = flag.cancelled() => {},
                    }
                }
            }
        }
    }
}

impl UploadSessionCache {
    pub fn new() -> Self {
        Self::with_cancel_event(None)
    }

    pub fn with_cancel_event(cancel_event: Option<CancelFlag>) -> Self {
        Self {
            inner: Arc::new(UploadSessionCacheInner {
                remote_types: Arc::new(Mutex::new(HashMap::new())),
                created_remote_dirs: Arc::new(Mutex::new(HashSet::new())),
                remote_buffer_options: Arc::new(Mutex::new(HashMap::new())),
                budget: Arc::new(Mutex::new(None)),
                hash_sem: Arc::new(Mutex::new(None)),
                cancel_event,
                remote_type_flights: Arc::new(SingleFlight::new()),
                buffer_option_flights: Arc::new(SingleFlight::new()),
                mkdir_flights: Arc::new(SingleFlight::new()),
            }),
        }
    }

    pub fn set_budget(&self, budget: UploadBudget) {
        *self
            .inner
            .budget
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(budget);
    }

    pub fn budget(&self) -> Option<UploadBudget> {
        self.inner
            .budget
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }

    pub fn set_hash_sem(&self, semaphore: Arc<Semaphore>) {
        *self
            .inner
            .hash_sem
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(semaphore);
    }

    pub fn get_or_init_hash_sem(&self, concurrency: usize) -> Arc<Semaphore> {
        let mut slot = self
            .inner
            .hash_sem
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Some(sem) = slot.as_ref() {
            return sem.clone();
        }
        let sem = Arc::new(Semaphore::new(concurrency.max(1)));
        *slot = Some(sem.clone());
        sem
    }

    pub fn cancel_event(&self) -> Option<CancelFlag> {
        self.inner.cancel_event.clone()
    }

    pub fn remote_types_snapshot(&self) -> HashMap<String, Option<String>> {
        self.inner
            .remote_types
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }

    pub fn created_remote_dirs_snapshot(&self) -> HashSet<String> {
        self.inner
            .created_remote_dirs
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }

    pub fn remote_buffer_options_snapshot(&self) -> HashMap<String, HashMap<String, String>> {
        self.inner
            .remote_buffer_options
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }

    fn set_remote_type(&self, remote_key: &str, kind: Option<String>) {
        self.inner
            .remote_types
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .insert(remote_key.to_owned(), kind);
    }

    async fn initialize_remote_type(
        &self,
        remote_key: &str,
        settings: &RuntimeSettings,
        wait_stop: Option<CancelFlag>,
    ) -> Result<Option<String>, UploadBudgetError> {
        if let Some(existing) = self
            .inner
            .remote_types
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .get(remote_key)
            .cloned()
        {
            return Ok(existing);
        }
        let cache = self.clone();
        let settings = settings.clone();
        let key_owned = remote_key.to_owned();
        self.inner
            .remote_type_flights
            .run(remote_key, wait_stop, move || {
                Box::pin(async move {
                    let cancel = cache.cancel_event();
                    let kind = detect_remote_type(&settings, cancel.clone()).await;
                    if cancel.as_ref().is_none_or(|flag| !flag.is_cancelled()) {
                        cache.set_remote_type(&key_owned, kind.clone());
                    }
                    kind
                })
            })
            .await
    }

    async fn initialize_buffer_options(
        &self,
        rclone: &str,
        remote_name: &str,
        remote_key: &str,
        wait_stop: Option<CancelFlag>,
    ) -> Result<HashMap<String, String>, UploadBudgetError> {
        if let Some(existing) = self
            .inner
            .remote_buffer_options
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .get(remote_key)
            .cloned()
        {
            return Ok(existing);
        }
        let cache = self.clone();
        let rclone = rclone.to_owned();
        let remote_name = remote_name.to_owned();
        let key_owned = remote_key.to_owned();
        let flight_key = key_owned.clone();
        self.inner
            .buffer_option_flights
            .run(&flight_key, wait_stop, move || {
                let key_owned = key_owned.clone();
                Box::pin(async move {
                    let cancel = cache.cancel_event();
                    let options = read_remote_buffer_options(&rclone, &remote_name, cancel).await;
                    if cache
                        .cancel_event()
                        .as_ref()
                        .is_none_or(|flag| !flag.is_cancelled())
                    {
                        cache
                            .inner
                            .remote_buffer_options
                            .lock()
                            .unwrap_or_else(|poisoned| poisoned.into_inner())
                            .insert(key_owned, options.clone());
                    }
                    options
                })
            })
            .await
    }

    async fn initialize_mkdir(
        &self,
        rclone: &str,
        remote_dir: &str,
        settings: &RuntimeSettings,
        wait_stop: Option<CancelFlag>,
    ) -> Result<(i32, String, String), UploadBudgetError> {
        if self
            .inner
            .created_remote_dirs
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .contains(remote_dir)
        {
            return Ok((0, String::new(), String::new()));
        }
        let cache = self.clone();
        let rclone = rclone.to_owned();
        let remote_dir_owned = remote_dir.to_owned();
        let log_level = settings.rclone_log_level.clone();
        let timeout = settings.rclone_timeout_seconds.min(60) as f64;
        self.inner
            .mkdir_flights
            .run(remote_dir, wait_stop, move || {
                let dir_key = remote_dir_owned.clone();
                Box::pin(async move {
                    let cmd = vec![
                        rclone,
                        "mkdir".to_owned(),
                        remote_dir_owned,
                        format!("--log-level={log_level}"),
                    ];
                    let outcome =
                        run_cmd(&cmd, Some(timeout), cache.cancel_event(), None, None).await;
                    if outcome.0 == 0 {
                        cache
                            .inner
                            .created_remote_dirs
                            .lock()
                            .unwrap_or_else(|poisoned| poisoned.into_inner())
                            .insert(dir_key);
                    }
                    outcome
                })
            })
            .await
    }
}

#[derive(Debug, Error, PartialEq, Eq)]
pub enum UploadBudgetError {
    #[error("已取消")]
    Cancelled,
}

struct BudgetState {
    in_use: usize,
    used_bytes: u64,
    waiters: VecDeque<u64>,
    next_id: u64,
}

struct UploadBudgetInner {
    transfers: usize,
    max_bytes: u64,
    state: Mutex<BudgetState>,
    notify: Notify,
}

#[derive(Clone)]
pub struct UploadBudget {
    inner: Arc<UploadBudgetInner>,
}

pub struct UploadBudgetGuard {
    budget: UploadBudget,
    granted: usize,
    weight: u64,
}

impl UploadBudgetGuard {
    pub fn granted(&self) -> usize {
        self.granted
    }
}

impl Drop for UploadBudgetGuard {
    fn drop(&mut self) {
        if self.granted > 0 {
            let mut state = self
                .budget
                .inner
                .state
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            state.in_use = state.in_use.saturating_sub(self.granted);
            state.used_bytes = state
                .used_bytes
                .saturating_sub((self.granted as u64).saturating_mul(self.weight));
            drop(state);
            self.budget.inner.notify.notify_waiters();
        }
    }
}

struct WaiterCleanup {
    budget: UploadBudget,
    id: u64,
    active: bool,
}

impl Drop for WaiterCleanup {
    fn drop(&mut self) {
        if !self.active {
            return;
        }
        let mut state = self
            .budget
            .inner
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Some(index) = state.waiters.iter().position(|id| *id == self.id) {
            state.waiters.remove(index);
        }
        drop(state);
        self.budget.inner.notify.notify_waiters();
    }
}

impl UploadBudget {
    pub fn new(transfers: usize, max_bytes: u64) -> Self {
        Self {
            inner: Arc::new(UploadBudgetInner {
                transfers: transfers.max(1),
                max_bytes: max_bytes.max(1),
                state: Mutex::new(BudgetState {
                    in_use: 0,
                    used_bytes: 0,
                    waiters: VecDeque::new(),
                    next_id: 0,
                }),
                notify: Notify::new(),
            }),
        }
    }

    pub fn max_bytes(&self) -> u64 {
        self.inner.max_bytes
    }

    pub async fn reserve(
        &self,
        requested: usize,
        bytes_per_file: u64,
        stop: Option<CancelFlag>,
        mut on_wait: Option<Box<dyn FnOnce() + Send>>,
    ) -> Result<UploadBudgetGuard, UploadBudgetError> {
        if requested == 0 {
            return Ok(UploadBudgetGuard {
                budget: self.clone(),
                granted: 0,
                weight: 0,
            });
        }
        let weight = bytes_per_file.max(1).min(self.inner.max_bytes.max(1));
        let waiter_id = {
            let mut state = self
                .inner
                .state
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            state.next_id = state.next_id.wrapping_add(1);
            let id = state.next_id;
            state.waiters.push_back(id);
            id
        };
        let mut cleanup = WaiterCleanup {
            budget: self.clone(),
            id: waiter_id,
            active: true,
        };
        let mut notified_wait = false;
        loop {
            if stop.as_ref().is_some_and(|flag| flag.is_cancelled()) {
                return Err(UploadBudgetError::Cancelled);
            }
            let notified = self.inner.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            {
                let mut state = self
                    .inner
                    .state
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                if state.waiters.front() == Some(&waiter_id) {
                    let available_transfers = self.inner.transfers.saturating_sub(state.in_use);
                    let available_factor =
                        (self.inner.max_bytes.saturating_sub(state.used_bytes) / weight) as usize;
                    let granted = requested.min(available_transfers).min(available_factor);
                    if granted > 0 {
                        state.waiters.pop_front();
                        state.in_use = state.in_use.saturating_add(granted);
                        state.used_bytes = state
                            .used_bytes
                            .saturating_add((granted as u64).saturating_mul(weight));
                        cleanup.active = false;
                        drop(state);
                        self.inner.notify.notify_waiters();
                        return Ok(UploadBudgetGuard {
                            budget: self.clone(),
                            granted,
                            weight,
                        });
                    }
                }
            }
            if !notified_wait {
                notified_wait = true;
                if let Some(callback) = on_wait.take() {
                    callback();
                }
            }
            match stop.as_ref() {
                None => notified.await,
                Some(flag) => {
                    tokio::select! {
                        _ = &mut notified => {},
                        _ = flag.cancelled() => {},
                    }
                }
            }
        }
    }
}

pub fn parse_rclone_json_line(line: &str) -> Option<Map<String, Value>> {
    let text = line.trim();
    if text.is_empty() || !text.starts_with('{') {
        return None;
    }
    match serde_json::from_str::<Value>(text) {
        Ok(Value::Object(map)) => Some(map),
        _ => None,
    }
}

pub fn summarize_rclone_error(
    raw_lines: &[String],
    rc: i32,
    remote_type: Option<&str>,
    action: &str,
) -> (String, String) {
    let cleaned: Vec<String> = raw_lines
        .iter()
        .map(|line| line.trim().to_owned())
        .filter(|line| !line.is_empty())
        .collect();
    let joined_lower = cleaned.join("\n").to_lowercase();
    let rtype = remote_type.unwrap_or("").trim().to_lowercase();
    let user_rate_limited = joined_lower.contains("userratelimitexceeded")
        || joined_lower.contains("user rate limit exceeded");
    if joined_lower.contains("upload limit")
        || (user_rate_limited && (rc == 7 || joined_lower.contains("fatal error")))
    {
        let message =
            "已达到 Google Drive 每日 750GB 上传上限（请等待配额恢复或切换网盘后重试）".to_owned();
        return (message.clone(), message);
    }
    if [
        "storagequotaexceeded",
        "storage quota has been exceeded",
        "quota exceeded",
        "insufficient storage",
        "space is full",
        "file_space_not_enough",
    ]
    .iter()
    .any(|marker| joined_lower.contains(marker))
    {
        let label = if rtype == "drive" {
            "Google Drive"
        } else {
            "远端网盘"
        };
        let message = format!("{label}存储空间已满，无法继续上传（本地文件已保留）");
        return (message.clone(), message);
    }
    let informative: Vec<&String> = cleaned
        .iter()
        .filter(|line| {
            let low = line.to_lowercase();
            !GENERIC_RCLONE_EXACT.contains(&low.as_str())
                && !GENERIC_RCLONE_PREFIXES
                    .iter()
                    .any(|prefix| low.starts_with(prefix))
        })
        .collect();
    if let Some(chosen) = informative.last() {
        let mut chosen = (*chosen).clone();
        if let Some(index) = chosen.to_lowercase().rfind("last error was:") {
            let tail = chosen[index + "last error was:".len()..].trim();
            if !tail.is_empty() {
                chosen = tail.to_owned();
            }
        }
        if rtype == "drive" && rc == 7 && chosen.to_lowercase().contains("rate limit") {
            let message =
                "已达到 Google Drive 每日 750GB 上传上限（请等待配额恢复或切换网盘后重试）"
                    .to_owned();
            return (message.clone(), message);
        }
        return (chosen, String::new());
    }
    if rtype == "drive" && rc == 7 {
        let message =
            "Google Drive 返回致命错误（通常为每日 750GB 上传上限或网盘空间已满），已保留本地文件"
                .to_owned();
        return (message.clone(), message);
    }
    if let Some(last) = cleaned.last() {
        return (last.clone(), String::new());
    }
    (format!("rclone {action} 返回 {rc}"), String::new())
}

pub fn classify_rclone_limit_kind(fatal_limit_error: &str) -> &'static str {
    let text = fatal_limit_error.trim().to_lowercase();
    if text.is_empty() {
        return "";
    }
    if [
        "存储空间已满",
        "storagequotaexceeded",
        "storage quota",
        "insufficient storage",
        "space is full",
        "file_space_not_enough",
    ]
    .iter()
    .any(|marker| text.contains(marker))
    {
        return "storage_full";
    }
    "upload_limit"
}

fn python_timeout_string(timeout: Option<f64>) -> String {
    match timeout {
        Some(value) if value.fract() == 0.0 && value.abs() < 1e16 => format!("{}", value as i64),
        Some(value) => format!("{value}"),
        None => "None".to_owned(),
    }
}

pub async fn run_cmd(
    cmd: &[String],
    timeout: Option<f64>,
    cancel: Option<CancelFlag>,
    on_stderr_line: Option<RcloneStderrCallback>,
    on_stdout_chunk: Option<RcloneStdoutConsumer>,
) -> (i32, String, String) {
    let mut env: HashMap<String, String> = std::env::vars().collect();
    env.entry("GOGC".to_owned())
        .or_insert_with(|| "50".to_owned());
    env.entry("GOMEMLIMIT".to_owned())
        .or_insert_with(|| "256MiB".to_owned());
    let filter_stderr = on_stderr_line.as_ref().map(|callback| {
        let callback = callback.clone();
        Box::new(move |line: &str| -> Option<String> {
            callback(line);
            let Some(parsed) = parse_rclone_json_line(line) else {
                return Some(line.to_owned());
            };
            if parsed.get("stats").is_some_and(Value::is_object) {
                return None;
            }
            let level = parsed
                .get("level")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_lowercase();
            if matches!(level.as_str(), "error" | "critical" | "fatal" | "warning") {
                let msg = parsed
                    .get("msg")
                    .map(|value| match value {
                        Value::String(text) => text.clone(),
                        Value::Null => String::new(),
                        other => other.to_string(),
                    })
                    .unwrap_or_default();
                return Some(msg.trim().to_owned());
            }
            None
        }) as Box<dyn FnMut(&str) -> Option<String> + Send>
    });
    let is_upload_transfer = cmd
        .get(1)
        .is_some_and(|action| matches!(action.as_str(), "copy" | "copyto"));
    let capture_stdout = cmd
        .get(1)
        .is_none_or(|action| !matches!(action.as_str(), "copy" | "copyto" | "mkdir"));
    let options = ProcessOptions {
        timeout: timeout.map(|value| Duration::from_secs_f64(value.max(0.0))),
        cancel,
        env: Some(env),
        capture_stdout,
        consume_stdout: on_stdout_chunk,
        filter_stderr,
        track_upload_net: is_upload_transfer,
    };
    let result = run_bounded_process(cmd, options).await;
    let (rc, out, mut err) = match result {
        Ok(output) => (output.exit_code, output.stdout, output.stderr),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            return (127, String::new(), format!("找不到可执行文件: {error}"));
        }
        Err(error) if error.kind() == std::io::ErrorKind::InvalidData => {
            return (1, String::new(), format!("ValueError: {error}"));
        }
        Err(error) => {
            return (1, String::new(), format!("OSError: {error}"));
        }
    };
    if rc == 130 {
        err = format!("{err}\nrclone 执行已取消").trim().to_owned();
    } else if rc == 124 {
        err = format!(
            "{err}\nrclone 执行超时（{}s）",
            python_timeout_string(timeout)
        )
        .trim()
        .to_owned();
    }
    (rc, out, err)
}

fn parse_listremotes_long(output: &str) -> Vec<(String, String)> {
    let mut mapping: Vec<(String, String)> = Vec::new();
    for line in output.lines() {
        let parts: Vec<&str> = line.split_whitespace().collect();
        if parts.is_empty() {
            continue;
        }
        let name = parts[0].trim_end_matches(':');
        if name.is_empty() || name.eq_ignore_ascii_case("name") || name.chars().all(|ch| ch == '-')
        {
            continue;
        }
        let rtype = parts
            .get(1)
            .map(|value| value.trim().to_lowercase())
            .unwrap_or_default();
        if let Some(existing) = mapping.iter_mut().find(|(key, _)| key == name) {
            existing.1 = rtype;
        } else {
            mapping.push((name.to_owned(), rtype));
        }
    }
    mapping
}

pub async fn list_rclone_remotes(
    settings: &RuntimeSettings,
    cancel_event: Option<CancelFlag>,
) -> Vec<RcloneRemote> {
    let rclone = {
        let value = settings.rclone_bin.trim();
        if value.is_empty() {
            "rclone".to_owned()
        } else {
            value.to_owned()
        }
    };
    let timeout = settings.rclone_timeout_seconds.min(30) as f64;
    let first_cmd = vec![
        rclone.clone(),
        "listremotes".to_owned(),
        "--long".to_owned(),
    ];
    let (rc, out, _) = run_cmd(&first_cmd, Some(timeout), cancel_event.clone(), None, None).await;
    if rc == 0 && !out.trim().is_empty() {
        return parse_listremotes_long(&out)
            .into_iter()
            .map(|(name, remote_type)| RcloneRemote { name, remote_type })
            .collect();
    }
    let second_cmd = vec![rclone, "listremotes".to_owned()];
    let (rc2, out2, _) = run_cmd(&second_cmd, Some(timeout), cancel_event, None, None).await;
    if rc2 == 0 && !out2.trim().is_empty() {
        return out2
            .lines()
            .filter_map(|line| {
                let name = line.trim().trim_end_matches(':').to_owned();
                (!name.is_empty()).then_some(RcloneRemote {
                    name,
                    remote_type: String::new(),
                })
            })
            .collect();
    }
    Vec::new()
}

pub async fn detect_remote_type(
    settings: &RuntimeSettings,
    cancel_event: Option<CancelFlag>,
) -> Option<String> {
    let rclone = {
        let value = settings.rclone_bin.trim();
        if value.is_empty() {
            "rclone".to_owned()
        } else {
            value.to_owned()
        }
    };
    let remote = settings
        .rclone_remote
        .trim()
        .trim_end_matches(':')
        .to_owned();
    if remote.is_empty() {
        return None;
    }
    let cmd = vec![rclone, "listremotes".to_owned(), "--long".to_owned()];
    let (rc, out, _) = run_cmd(
        &cmd,
        Some(settings.rclone_timeout_seconds.min(60) as f64),
        cancel_event,
        None,
        None,
    )
    .await;
    if rc == 0 && !out.trim().is_empty() {
        let remotes = parse_listremotes_long(&out);
        if let Some((_, rtype)) = remotes.iter().find(|(name, _)| name == &remote)
            && !rtype.is_empty()
        {
            return Some(rtype.clone());
        }
    }
    if remote.eq_ignore_ascii_case("pikpak") {
        Some("pikpak".to_owned())
    } else {
        None
    }
}

fn valid_remote_name(remote: &str) -> bool {
    REMOTE_NAME_RE.is_match(remote) && remote != "." && remote != ".."
}

fn valid_remote_path(path: &str) -> bool {
    if path
        .chars()
        .any(|ch| matches!(ch, '\\' | ':') || (ch as u32) <= 0x1f || (ch as u32) == 0x7f)
    {
        return false;
    }
    path.split('/').all(|part| part != "." && part != "..")
}

pub fn build_remote_dir(
    settings: &RuntimeSettings,
    uploader_folder: &str,
    site: &str,
) -> Result<String, String> {
    let remote_raw = settings.rclone_remote.trim();
    let remote = if remote_raw.is_empty() {
        "pikpak"
    } else {
        remote_raw
    }
    .trim_end_matches(':');
    if !valid_remote_name(remote) {
        return Err("rclone 远端名称无效，请使用 rclone.conf 中的名称".to_owned());
    }
    let norm_site = {
        let value = site.trim();
        if value.is_empty() { "pornhub" } else { value }
    }
    .to_lowercase();
    let base = if matches!(norm_site.as_str(), "xhamster" | "xh") {
        let raw = if settings.rclone_xh_remote_base_dir.is_empty() {
            "xHamster"
        } else {
            settings.rclone_xh_remote_base_dir.as_str()
        };
        raw.trim().trim_matches('/').to_owned()
    } else {
        let raw = if settings.rclone_remote_base_dir.is_empty() {
            "Pornhub"
        } else {
            settings.rclone_remote_base_dir.as_str()
        };
        raw.trim().trim_matches('/').to_owned()
    };
    let sub = {
        let raw = if uploader_folder.is_empty() {
            "Ungrouped"
        } else {
            uploader_folder
        };
        raw.trim().trim_matches('/').to_owned()
    };
    if !valid_remote_path(&base) || !valid_remote_path(&sub) {
        return Err("rclone 目标目录含不受支持的路径成分".to_owned());
    }
    if base.is_empty() {
        Ok(format!("{remote}:{sub}"))
    } else {
        Ok(format!("{remote}:{base}/{sub}"))
    }
}

/// Resolve the relative remote path for an upload entry, applying an optional
/// validated custom filename while keeping the local parent directory.
pub fn resolve_upload_remote_rel(relative: &str, custom_name: Option<&str>) -> String {
    let custom = custom_name.map(str::trim).unwrap_or("");
    if !custom.is_empty()
        && !custom.contains('/')
        && !custom.contains('\\')
        && !custom.contains('\n')
        && !custom.contains('\r')
    {
        let parent_rel = Path::new(relative)
            .parent()
            .map(|parent| parent.to_string_lossy().replace('\\', "/"))
            .unwrap_or_default();
        if parent_rel.is_empty() || parent_rel == "." {
            custom.to_owned()
        } else {
            format!("{parent_rel}/{custom}")
        }
    } else {
        relative.to_owned()
    }
}

pub fn should_ignore_rclone_checksum(settings: &RuntimeSettings, effective_type: &str) -> bool {
    let mode = {
        let value = settings.rclone_checksum_mode.trim();
        if value.is_empty() { "auto" } else { value }
    }
    .to_lowercase();
    if mode == "ignore" {
        return true;
    }
    if mode == "always" {
        return false;
    }
    !RCLONE_INLINE_HASH_BACKENDS.contains(&effective_type.trim().to_lowercase().as_str())
}

pub fn build_rclone_copy_opts(
    settings: &RuntimeSettings,
    remote_type: Option<&str>,
    stream_stats: bool,
    force: bool,
) -> Vec<String> {
    let raw_level = {
        let value = settings.rclone_log_level.trim();
        if value.is_empty() { "ERROR" } else { value }
    }
    .to_uppercase();
    let effective_log_level = if matches!(raw_level.as_str(), "DEBUG" | "INFO") {
        raw_level
    } else {
        "INFO".to_owned()
    };
    let mut opts = vec![
        "--no-traverse".to_owned(),
        format!("--transfers={}", settings.rclone_transfers),
        format!("--checkers={}", settings.rclone_checkers),
    ];
    if force {
        opts.push("--ignore-times".to_owned());
    } else if settings.rclone_ignore_size {
        opts.push("--ignore-size".to_owned());
    } else {
        opts.push("--size-only".to_owned());
    }
    let effective_type = match remote_type {
        Some(value) if !value.trim().is_empty() => value.trim().to_lowercase(),
        _ => {
            let remote = settings
                .rclone_remote
                .trim()
                .trim_end_matches(':')
                .to_lowercase();
            if remote == "pikpak" {
                "pikpak".to_owned()
            } else {
                String::new()
            }
        }
    };
    if should_ignore_rclone_checksum(settings, &effective_type) {
        opts.push("--ignore-checksum".to_owned());
    }
    if effective_type == "pikpak" {
        opts.push(format!(
            "--pikpak-upload-concurrency={}",
            settings.rclone_pikpak_upload_concurrency
        ));
        opts.push(format!(
            "--pikpak-chunk-size={}",
            settings.rclone_pikpak_chunk_size
        ));
    } else if effective_type == "drive" {
        let drive_chunk = settings.rclone_drive_chunk_size.trim();
        if !drive_chunk.is_empty() {
            opts.push(format!("--drive-chunk-size={drive_chunk}"));
        }
        if settings.rclone_drive_stop_on_upload_limit {
            opts.push("--drive-stop-on-upload-limit".to_owned());
        }
    }
    if settings.rclone_tpslimit > 0 {
        opts.push(format!("--tpslimit={}", settings.rclone_tpslimit));
        if settings.rclone_tpslimit_burst > 0 {
            opts.push(format!(
                "--tpslimit-burst={}",
                settings.rclone_tpslimit_burst
            ));
        }
    }
    let mut blocked: Vec<&str> = vec![
        "--log-level",
        "--use-json-log",
        "--log-format",
        "--stats",
        "--stats-log-level",
    ];
    if force {
        blocked.extend([
            "--size-only",
            "--ignore-size",
            "--ignore-existing",
            "--ignore-times",
            "--update",
            "--compare-dest",
            "--copy-dest",
        ]);
    }
    let extra_flags = parse_safe_rclone_extra_flags(&settings.rclone_extra_flags, &blocked, false)
        .unwrap_or_default();
    let flag_names: HashSet<String> = extra_flags
        .iter()
        .filter_map(|flag| {
            flag.strip_prefix("--")
                .map(|_| flag.split_once('=').map(|(name, _)| name).unwrap_or(flag))
        })
        .map(str::to_lowercase)
        .collect();
    if !flag_names.contains("--buffer-size") {
        opts.push("--buffer-size=8Mi".to_owned());
    }
    if !flag_names.contains("--use-mmap") {
        opts.push("--use-mmap".to_owned());
    }
    if !flag_names.contains("--contimeout") {
        opts.push("--contimeout=20s".to_owned());
    }
    if !flag_names.contains("--timeout") {
        opts.push("--timeout=45s".to_owned());
    }
    opts.extend(extra_flags);
    opts.push(format!("--log-level={effective_log_level}"));
    opts.push("--use-json-log".to_owned());
    if stream_stats {
        opts.push("--stats=300ms".to_owned());
        opts.push("--stats-log-level=NOTICE".to_owned());
    } else {
        opts.push("--stats=0".to_owned());
    }
    opts
}

async fn read_remote_buffer_options(
    rclone: &str,
    remote: &str,
    stop: Option<CancelFlag>,
) -> HashMap<String, String> {
    let cmd = vec![
        rclone.to_owned(),
        "config".to_owned(),
        "redacted".to_owned(),
        remote.to_owned(),
    ];
    let (rc, output, _) = run_cmd(&cmd, Some(15.0), stop, None, None).await;
    if rc != 0 {
        return HashMap::new();
    }
    let mut options = HashMap::new();
    for line in output.lines() {
        if let Some((key, value)) = line.split_once('=') {
            let key = key.trim();
            if REMOTE_BUFFER_KEYS.contains(&key) {
                options.insert(key.to_owned(), value.trim().to_owned());
            }
        }
    }
    options
}

fn positive_int(value: &str, default: usize) -> usize {
    value
        .parse::<i64>()
        .ok()
        .map(|parsed| parsed.max(1) as usize)
        .unwrap_or(default)
}

fn env_nonempty(name: &str) -> Option<String> {
    std::env::var(name)
        .ok()
        .map(|value| value.trim().to_owned())
        .filter(|value| !value.is_empty())
}

/// Per-file transfer and memory plan for one rclone copy/copyto command.
///
/// Chunked backends (PikPak, S3, SFTP, ...) run `concurrency` chunks of
/// `chunk_bytes` per file in parallel. The plan caps that concurrency so the
/// estimated memory of a single file fits the active upload budget, and falls
/// back to one file transfer and one chunk when even a single chunk is larger
/// than the whole budget.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UploadCopyBudgetPlan {
    /// File transfers requested from the budget for this command.
    pub transfers: usize,
    /// Memory charged per granted file transfer, never above the budget.
    pub bytes_per_file: u64,
    /// Estimated memory per file after applying the effective concurrency.
    pub estimated_bytes_per_file: u64,
    /// Upload budget the plan was derived from.
    pub budget_bytes: u64,
    /// Effective chunk/part size for the backend; zero without a chunk model.
    pub chunk_bytes: u64,
    /// In-flight buffer announced to rclone (`--buffer-size`).
    pub buffer_bytes: u64,
    /// Chunk concurrency configured for the backend.
    pub configured_chunk_concurrency: usize,
    /// Chunk concurrency that fits the budget and is passed to rclone.
    pub effective_chunk_concurrency: usize,
    /// True when a single chunk alone is larger than the whole budget.
    pub chunk_exceeds_budget: bool,
    /// True when even a single chunk/file estimate cannot fit the budget.
    pub over_budget: bool,
    /// True when the effective chunk concurrency is below the configured one.
    pub downgraded: bool,
    /// rclone flag carrying the per-file chunk concurrency, if any.
    pub concurrency_flag: Option<&'static str>,
}

impl UploadCopyBudgetPlan {
    /// Log line describing an automatic downgrade or an over-budget setup.
    /// Returns `None` when the configured concurrency already fits the budget.
    pub fn adjustment_message(&self) -> Option<String> {
        let flag_note = self
            .concurrency_flag
            .map(|flag| format!("（{flag}={}）", self.effective_chunk_concurrency))
            .unwrap_or_default();
        if self.over_budget {
            return Some(format!(
                "[上传预算] 配置超出内存预算：预算 {}，分块 {}，配置分块并发 {} → 生效 {}{}，--transfers 限制为 1；单文件估算内存 {} 仍超过预算，请降低分块大小或提高上传缓冲预算",
                format_mib(self.budget_bytes),
                format_mib(self.chunk_bytes),
                self.configured_chunk_concurrency,
                self.effective_chunk_concurrency,
                flag_note,
                format_mib(self.estimated_bytes_per_file),
            ));
        }
        if !self.downgraded {
            return None;
        }
        Some(format!(
            "[上传预算] 分块并发自动降档：配置 {} → 生效 {}{}；预算 {}，分块 {}，缓冲 {}，按生效并发估算单文件内存 {}",
            self.configured_chunk_concurrency,
            self.effective_chunk_concurrency,
            flag_note,
            format_mib(self.budget_bytes),
            format_mib(self.chunk_bytes),
            format_mib(self.buffer_bytes),
            format_mib(self.estimated_bytes_per_file),
        ))
    }
}

fn format_mib(bytes: u64) -> String {
    if bytes.is_multiple_of(MIB) {
        format!("{} MiB", bytes / MIB)
    } else {
        format!("{:.2} MiB", bytes as f64 / MIB as f64)
    }
}

fn chunk_concurrency_flag(backend: &str) -> Option<&'static str> {
    match backend {
        "pikpak" => Some("--pikpak-upload-concurrency"),
        "s3" => Some("--s3-upload-concurrency"),
        "sftp" => Some("--sftp-concurrency"),
        _ => None,
    }
}

/// Derive the transfer request, effective per-file chunk concurrency and
/// memory estimate for one rclone copy/copyto command under `budget_bytes`.
pub fn plan_copy_budget(
    cmd: &[String],
    remote_type: Option<&str>,
    remote_options: &HashMap<String, String>,
    file_count: usize,
    largest_file: u64,
    budget_bytes: u64,
) -> UploadCopyBudgetPlan {
    let mut flags: HashMap<String, String> = HashMap::new();
    let mut index = 4usize;
    while index < cmd.len() {
        let token = &cmd[index];
        if let Some((name, value)) = token.split_once('=') {
            if is_rclone_value_flag(name) {
                flags.insert(name.to_owned(), value.to_owned());
            }
        } else if is_rclone_value_flag(token)
            && let Some(value) = cmd.get(index + 1)
        {
            flags.insert(token.clone(), value.clone());
            index += 1;
        }
        index += 1;
    }
    let transfers = file_count.min(positive_int(
        flags.get("--transfers").map(String::as_str).unwrap_or("1"),
        1,
    ));
    let buffer_bytes = rclone_size_bytes(
        flags
            .get("--buffer-size")
            .map(String::as_str)
            .unwrap_or("8Mi"),
        8 * 1024 * 1024,
    );
    let backend = remote_type.unwrap_or("").trim().to_lowercase();
    let Some(default_size) = CHUNK_SIZE_DEFAULTS
        .iter()
        .find(|(name, _)| *name == backend)
        .map(|(_, size)| *size)
    else {
        let weight = if backend == "webdav" {
            buffer_bytes
        } else {
            budget_bytes.max(UPLOAD_BUFFER_BUDGET)
        };
        let charged = weight.min(budget_bytes.max(1));
        return UploadCopyBudgetPlan {
            transfers,
            bytes_per_file: charged,
            estimated_bytes_per_file: charged,
            budget_bytes,
            chunk_bytes: 0,
            buffer_bytes,
            configured_chunk_concurrency: 1,
            effective_chunk_concurrency: 1,
            chunk_exceeds_budget: false,
            over_budget: false,
            downgraded: false,
            concurrency_flag: None,
        };
    };
    let remote = cmd
        .get(3)
        .and_then(|value| value.split_once(':').map(|(name, _)| name))
        .unwrap_or("")
        .to_uppercase()
        .replace(['-', ' '], "_");
    let option = |name: &str, default: &str| -> String {
        let flag_name = format!("--{backend}-{}", name.replace('_', "-"));
        if let Some(value) = flags.get(&flag_name).filter(|value| !value.is_empty()) {
            return (*value).clone();
        }
        let upper = name.to_uppercase();
        for env_name in [
            format!("RCLONE_CONFIG_{remote}_{upper}"),
            format!("RCLONE_{}_{upper}", backend.to_uppercase()),
            format!("RCLONE_{upper}"),
        ] {
            if let Some(value) = env_nonempty(&env_name) {
                return value;
            }
        }
        if let Some(value) = remote_options.get(name).filter(|value| !value.is_empty()) {
            return value.clone();
        }
        default.to_owned()
    };
    let chunk_bytes = rclone_size_bytes(
        &option("chunk_size", default_size),
        rclone_size_bytes(default_size, 0),
    );
    let mut concurrency = CHUNK_CONCURRENCY_DEFAULTS
        .iter()
        .find(|(name, _)| *name == backend)
        .map(|(_, value)| *value)
        .unwrap_or(1);
    if CHUNK_CONCURRENCY_DEFAULTS
        .iter()
        .any(|(name, _)| *name == backend)
    {
        let name = if backend == "sftp" {
            "concurrency"
        } else {
            "upload_concurrency"
        };
        concurrency = positive_int(
            &option(name, &concurrency.to_string()),
            concurrency as usize,
        ) as i64;
    }
    let mut chunk_bytes = chunk_bytes;
    if matches!(backend.as_str(), "s3" | "pikpak") {
        let part_limit: u128 = if backend == "s3" {
            positive_int(&option("max_upload_parts", "10000"), 10000) as u128
        } else {
            10000
        };
        let mib = 1024u128 * 1024;
        let product = part_limit.saturating_mul(mib);
        if product > 0 {
            let numerator = largest_file as u128 + product - 1;
            let rounded = (numerator / product).saturating_mul(mib);
            chunk_bytes = chunk_bytes.max(rounded.min(u64::MAX as u128) as u64);
        }
    }
    let configured_chunk_concurrency = concurrency.max(1) as usize;
    let mut effective_chunk_concurrency = match budget_bytes.checked_div(chunk_bytes) {
        Some(per_budget) => per_budget.max(1).min(configured_chunk_concurrency as u64) as usize,
        None => configured_chunk_concurrency,
    };
    let mut estimated_bytes_per_file =
        buffer_bytes.max(chunk_bytes.saturating_mul(effective_chunk_concurrency as u64));
    let over_budget = estimated_bytes_per_file > budget_bytes;
    if over_budget {
        effective_chunk_concurrency = 1;
        estimated_bytes_per_file = buffer_bytes.max(chunk_bytes);
    }
    let transfers = if over_budget { 1 } else { transfers };
    UploadCopyBudgetPlan {
        transfers,
        bytes_per_file: estimated_bytes_per_file.min(budget_bytes.max(1)),
        estimated_bytes_per_file,
        budget_bytes,
        chunk_bytes,
        buffer_bytes,
        configured_chunk_concurrency,
        effective_chunk_concurrency,
        chunk_exceeds_budget: chunk_bytes > budget_bytes,
        over_budget,
        downgraded: effective_chunk_concurrency < configured_chunk_concurrency,
        concurrency_flag: chunk_concurrency_flag(&backend),
    }
}

/// `(transfers, bytes_per_file)` view of [`plan_copy_budget`] used by callers
/// that only need the budget reservation request.
pub fn copy_budget_request(
    cmd: &[String],
    remote_type: Option<&str>,
    remote_options: &HashMap<String, String>,
    file_count: usize,
    largest_file: u64,
    budget_bytes: u64,
) -> (usize, u64) {
    let plan = plan_copy_budget(
        cmd,
        remote_type,
        remote_options,
        file_count,
        largest_file,
        budget_bytes,
    );
    (plan.transfers, plan.bytes_per_file)
}

pub fn can_trust_rclone_inline_verify(
    remote_type: Option<&str>,
    settings: &RuntimeSettings,
    copy_opts: &[String],
) -> bool {
    let backend = remote_type.unwrap_or("").trim().to_lowercase();
    if !RCLONE_INLINE_HASH_BACKENDS.contains(&backend.as_str()) {
        return false;
    }
    if should_ignore_rclone_checksum(settings, &backend) {
        return false;
    }
    if settings.rclone_ignore_size || settings.rclone_verify_download {
        return false;
    }
    if opt_enables_flag(copy_opts, "--ignore-checksum")
        || opt_enables_flag(copy_opts, "--ignore-size")
    {
        return false;
    }
    if env_nonempty("RCLONE_IGNORE_CHECKSUM")
        .is_some_and(|value| TRUTHY_ENV_VALUES.contains(&value.to_lowercase().as_str()))
    {
        return false;
    }
    if env_nonempty("RCLONE_IGNORE_SIZE")
        .is_some_and(|value| TRUTHY_ENV_VALUES.contains(&value.to_lowercase().as_str()))
    {
        return false;
    }
    true
}

fn opt_enables_flag(opts: &[String], flag_name: &str) -> bool {
    let mut enabled = false;
    let target = flag_name.to_lowercase();
    for token in opts {
        let (name, sep, value) = match token.split_once('=') {
            Some((name, value)) => (name, true, value),
            None => (token.as_str(), false, ""),
        };
        if name.to_lowercase() != target {
            continue;
        }
        enabled = if !sep {
            true
        } else {
            TRUTHY_ENV_VALUES.contains(&value.trim().to_lowercase().as_str())
        };
    }
    enabled
}

fn hex_bytes() -> [u8; 8] {
    use rand::RngCore;
    let mut random = [0u8; 8];
    rand::thread_rng().fill_bytes(&mut random);
    random
}

pub fn hash_file(
    path: &Path,
    algorithm: &str,
    stop: Option<&CancelFlag>,
) -> Result<String, HashError> {
    let cancelled = || stop.is_some_and(|flag| flag.is_cancelled());
    hash_file_with_check(path, algorithm, cancelled)
}

fn hash_file_with_check<F>(
    path: &Path,
    algorithm: &str,
    is_cancelled: F,
) -> Result<String, HashError>
where
    F: Fn() -> bool,
{
    enum Hasher {
        Md5(Md5),
        Sha1(Sha1),
        Sha256(Sha256),
    }
    impl Hasher {
        fn update(&mut self, data: &[u8]) {
            match self {
                Self::Md5(hasher) => hasher.update(data),
                Self::Sha1(hasher) => hasher.update(data),
                Self::Sha256(hasher) => hasher.update(data),
            }
        }
        fn finalize_hex(self) -> String {
            match self {
                Self::Md5(hasher) => hex::encode(hasher.finalize()),
                Self::Sha1(hasher) => hex::encode(hasher.finalize()),
                Self::Sha256(hasher) => hex::encode(hasher.finalize()),
            }
        }
    }
    let mut hasher = match algorithm.to_lowercase().as_str() {
        "md5" => Hasher::Md5(Md5::new()),
        "sha1" => Hasher::Sha1(Sha1::new()),
        "sha256" => Hasher::Sha256(Sha256::new()),
        _ => return Err(HashError::Unsupported),
    };
    let mut source = std::fs::File::open(path).map_err(|error| HashError::Io(error.to_string()))?;
    use std::io::Read;
    let mut buffer = vec![0u8; 1024 * 1024];
    loop {
        if is_cancelled() {
            return Err(HashError::Cancelled);
        }
        let read = source
            .read(&mut buffer)
            .map_err(|error| HashError::Io(error.to_string()))?;
        if read == 0 {
            return Ok(hasher.finalize_hex());
        }
        hasher.update(&buffer[..read]);
    }
}

pub struct PrehashTask {
    stop: CancelFlag,
    result: tokio::sync::watch::Receiver<Option<Option<String>>>,
    join: Mutex<Option<tokio::task::JoinHandle<()>>>,
}

impl PrehashTask {
    async fn wait(&self, cancel: Option<&CancelFlag>) -> Option<String> {
        loop {
            if let Some(value) = self.result.borrow().clone() {
                return value;
            }
            if cancel.is_some_and(|flag| flag.is_cancelled()) {
                return None;
            }
            let mut receiver = self.result.clone();
            let notified = receiver.changed();
            tokio::pin!(notified);
            // Re-check after creating the watch future to avoid a missed update.
            if let Some(value) = self.result.borrow().clone() {
                return value;
            }
            match cancel {
                Some(flag) => {
                    if flag.is_cancelled() {
                        return None;
                    }
                    tokio::select! {
                        _ = &mut notified => {},
                        _ = flag.cancelled() => return None,
                    }
                }
                None => {
                    if notified.await.is_err() {
                        return self.result.borrow().clone().flatten();
                    }
                }
            }
        }
    }

    async fn wait_done(&self) {
        let handle = {
            let mut slot = self
                .join
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            slot.take()
        };
        if let Some(handle) = handle {
            let _ = handle.await;
        }
    }
}

struct PrehashManager {
    algo: Option<String>,
    hash_sem: Arc<Semaphore>,
    cancel_event: Option<CancelFlag>,
    tasks: Mutex<HashMap<String, Arc<PrehashTask>>>,
}

impl PrehashManager {
    fn new(
        algo: Option<String>,
        hash_sem: Arc<Semaphore>,
        cancel_event: Option<CancelFlag>,
    ) -> Self {
        Self {
            algo,
            hash_sem,
            cancel_event,
            tasks: Mutex::new(HashMap::new()),
        }
    }

    fn ensure(&self, viewkey: &str, entry: &UploadEntry) -> Option<(String, Arc<PrehashTask>)> {
        let algo = self.algo.clone()?;
        let mut tasks = self
            .tasks
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Some(existing) = tasks.get(viewkey) {
            return Some((algo, existing.clone()));
        }
        let local_stop = CancelFlag::new();
        let (tx, rx) = tokio::sync::watch::channel(None);
        let sem = self.hash_sem.clone();
        let cancel = self.cancel_event.clone();
        let path = entry.path.clone();
        let snapshot = entry.snapshot;
        let algo_clone = algo.clone();
        let stop_clone = local_stop.clone();
        let handle = tokio::spawn(async move {
            let result: Option<String> = async {
                if stop_clone.is_cancelled()
                    || cancel.as_ref().is_some_and(|flag| flag.is_cancelled())
                {
                    return None;
                }
                let acquire = sem.clone().acquire_owned();
                tokio::pin!(acquire);
                let permit = tokio::select! {
                    result = &mut acquire => result.ok(),
                    _ = wait_any_cancel(&stop_clone, cancel.as_ref()) => None,
                };
                let permit = permit?;
                if stop_clone.is_cancelled()
                    || cancel.as_ref().is_some_and(|flag| flag.is_cancelled())
                {
                    drop(permit);
                    return None;
                }
                let cancel_inner = cancel.clone();
                let stop_inner = stop_clone.clone();
                let algo_inner = algo_clone.clone();
                tokio::task::spawn_blocking(move || {
                    let _permit = permit;
                    let cancelled = || {
                        stop_inner.is_cancelled()
                            || cancel_inner
                                .as_ref()
                                .is_some_and(|flag| flag.is_cancelled())
                    };
                    if cancelled() || file_snapshot(&path) != Some(snapshot) {
                        return None;
                    }
                    let digest = hash_file_with_check(&path, &algo_inner, cancelled).ok()?;
                    if cancelled() || file_snapshot(&path) != Some(snapshot) {
                        return None;
                    }
                    Some(digest)
                })
                .await
                .unwrap_or_default()
            }
            .await;
            let _ = tx.send(Some(result));
        });
        let task = Arc::new(PrehashTask {
            stop: local_stop,
            result: rx,
            join: Mutex::new(Some(handle)),
        });
        tasks.insert(viewkey.to_owned(), task.clone());
        Some((algo, task))
    }

    async fn stop(&self, keys: Option<&[String]>) {
        let tasks: Vec<Arc<PrehashTask>> = {
            let mut map = self
                .tasks
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            match keys {
                None => map.drain().map(|(_, task)| task).collect(),
                Some(keys) => {
                    let mut removed = Vec::new();
                    for key in keys {
                        if let Some(task) = map.remove(key) {
                            removed.push(task);
                        }
                    }
                    removed
                }
            }
        };
        for task in &tasks {
            task.stop.cancel();
        }
        for task in &tasks {
            task.wait_done().await;
        }
    }

    async fn stop_all(&self) {
        self.stop(None).await;
    }
}

async fn wait_any_cancel(local: &CancelFlag, outer: Option<&CancelFlag>) {
    if let Some(outer) = outer {
        tokio::select! {
            _ = local.cancelled() => {}
            _ = outer.cancelled() => {}
        }
    } else {
        local.cancelled().await;
    }
}

#[allow(clippy::too_many_arguments)]
pub async fn verify_remote_file_detailed(
    rclone: &str,
    remote_dir: &str,
    download_dir: &Path,
    local_path: &Path,
    relative: &str,
    snapshot: FileSnapshot,
    settings: &RuntimeSettings,
    remote_relative: Option<&str>,
    cancel_event: Option<CancelFlag>,
    prehash: Option<(String, Arc<PrehashTask>)>,
) -> RemoteVerification {
    let remote_rel = remote_relative.unwrap_or(relative).trim();
    let lsjson_cmd = vec![
        rclone.to_owned(),
        "lsjson".to_owned(),
        "--stat".to_owned(),
        "--no-mimetype".to_owned(),
        "--no-modtime".to_owned(),
        format!("{remote_dir}/{remote_rel}"),
        "--hash".to_owned(),
        format!("--log-level={}", settings.rclone_log_level),
    ];
    let (rc, stdout, stderr) = run_cmd(
        &lsjson_cmd,
        Some(settings.rclone_timeout_seconds.min(60) as f64),
        cancel_event.clone(),
        None,
        None,
    )
    .await;
    if rc != 0 || stdout.trim().is_empty() {
        let err_lines: Vec<&str> = stderr
            .lines()
            .map(str::trim)
            .filter(|line| !line.is_empty())
            .collect();
        let detail = err_lines
            .last()
            .map(|line| (*line).to_owned())
            .unwrap_or_else(|| format!("lsjson exit={rc}"));
        return RemoteVerification {
            ok: false,
            reason: format!("远端文件校验失败 ({detail})"),
            ..RemoteVerification::default()
        };
    }
    let meta: Value = match serde_json::from_str(stdout.trim()) {
        Ok(value) => value,
        Err(_) => {
            return RemoteVerification {
                ok: false,
                reason: "远端文件元数据解析失败".to_owned(),
                ..RemoteVerification::default()
            };
        }
    };
    let Some(meta) = meta.as_object() else {
        return RemoteVerification {
            ok: false,
            reason: "远端目标不是有效文件".to_owned(),
            ..RemoteVerification::default()
        };
    };
    if meta.get("IsDir") != Some(&Value::Bool(false)) {
        return RemoteVerification {
            ok: false,
            reason: "远端目标不是有效文件".to_owned(),
            ..RemoteVerification::default()
        };
    }
    let local_size = snapshot.st_size;
    let remote_size_value = meta.get("Size");
    let remote_size = remote_size_value.and_then(|value| match value {
        Value::Number(number) if number.is_u64() || number.is_i64() => number
            .as_u64()
            .or_else(|| number.as_i64().filter(|v| *v >= 0).map(|v| v as u64)),
        _ => None,
    });
    let remote_size_valid =
        remote_size == Some(local_size) && local_size >= settings.min_file_size_bytes.max(0) as u64;
    if !remote_size_valid {
        let display = match remote_size_value {
            Some(Value::Number(number)) => number.to_string(),
            Some(Value::Null) | None => "None".to_owned(),
            Some(other) => other.to_string(),
        };
        return RemoteVerification {
            ok: false,
            reason: format!("远端文件大小不匹配（远端 {display} != 本地 {local_size}）"),
            ..RemoteVerification::default()
        };
    }
    if let Some(hashes_value) = meta.get("Hashes")
        && let Some(hashes_obj) = hashes_value.as_object()
    {
        let mut hashes: HashMap<String, String> = HashMap::new();
        for (name, value) in hashes_obj {
            if let Value::String(text) = value {
                hashes.insert(name.to_lowercase().replace('-', ""), text.clone());
            }
        }
        for (name, width) in [("md5", 32usize), ("sha1", 40), ("sha256", 64)] {
            let Some(digest) = hashes.get(name) else {
                continue;
            };
            if digest.len() != width || !digest.chars().all(|ch| ch.is_ascii_hexdigit()) {
                continue;
            }
            let mut local_digest: Option<String> = None;
            if let Some((pre_algo, task)) = prehash.as_ref()
                && pre_algo == name
            {
                local_digest = task.wait(cancel_event.as_ref()).await;
                if cancel_event
                    .as_ref()
                    .is_some_and(|flag| flag.is_cancelled())
                {
                    return RemoteVerification {
                        ok: false,
                        reason: "已取消校验".to_owned(),
                        ..RemoteVerification::default()
                    };
                }
            }
            if local_digest.is_none() {
                let path = local_path.to_path_buf();
                let algo = name.to_owned();
                let cancel = cancel_event.clone();
                let computed =
                    tokio::task::spawn_blocking(move || hash_file(&path, &algo, cancel.as_ref()))
                        .await;
                let computed = match computed {
                    Ok(result) => result,
                    Err(_) => Err(HashError::Io("hash task failed".to_owned())),
                };
                match computed {
                    Ok(value) => local_digest = Some(value),
                    Err(HashError::Cancelled) => {
                        return RemoteVerification {
                            ok: false,
                            reason: "已取消校验".to_owned(),
                            ..RemoteVerification::default()
                        };
                    }
                    Err(HashError::Io(_)) => {
                        return RemoteVerification {
                            ok: false,
                            reason: "读取本地文件计算校验和失败".to_owned(),
                            ..RemoteVerification::default()
                        };
                    }
                    Err(HashError::Unsupported) => continue,
                }
            }
            if local_digest
                .as_deref()
                .is_some_and(|value| value.eq_ignore_ascii_case(digest))
            {
                return RemoteVerification {
                    ok: true,
                    ..RemoteVerification::default()
                };
            }
            return RemoteVerification {
                ok: false,
                reason: format!("远端 {} 校验和不匹配", name.to_uppercase()),
                hash_mismatch: true,
                ..RemoteVerification::default()
            };
        }
    }
    if !settings.rclone_verify_download {
        return RemoteVerification {
            ok: true,
            size_only: true,
            ..RemoteVerification::default()
        };
    }
    if remote_rel == relative {
        let list_path = match create_upload_file_list(&[relative.to_owned()], download_dir) {
            Ok(path) => path,
            Err(error) => {
                return RemoteVerification {
                    ok: false,
                    reason: format!("远端回下校验未通过 ({error})"),
                    ..RemoteVerification::default()
                };
            }
        };
        let cmd = vec![
            rclone.to_owned(),
            "check".to_owned(),
            download_dir.to_string_lossy().into_owned(),
            remote_dir.to_owned(),
            "--one-way".to_owned(),
            "--download".to_owned(),
            "--match".to_owned(),
            "-".to_owned(),
            "--files-from-raw".to_owned(),
            list_path.to_string_lossy().into_owned(),
            format!("--log-level={}", settings.rclone_log_level),
        ];
        let (rc, matching, stderr) = run_cmd(
            &cmd,
            Some(settings.rclone_timeout_seconds as f64),
            cancel_event.clone(),
            None,
            None,
        )
        .await;
        let _ = tokio::fs::remove_file(&list_path).await;
        if rc == 0 && matching.lines().any(|line| line == relative) {
            return RemoteVerification {
                ok: true,
                ..RemoteVerification::default()
            };
        }
        let err_lines: Vec<&str> = stderr
            .lines()
            .map(str::trim)
            .filter(|line| !line.is_empty())
            .collect();
        let detail = err_lines
            .last()
            .map(|line| (*line).to_owned())
            .unwrap_or_else(|| format!("check exit={rc}"));
        return RemoteVerification {
            ok: false,
            reason: format!("远端回下校验未通过 ({detail})"),
            ..RemoteVerification::default()
        };
    }
    let remote_digest = Arc::new(Mutex::new(Sha256::new()));
    let received = Arc::new(Mutex::new(0u64));
    let digest_for_chunk = remote_digest.clone();
    let received_for_chunk = received.clone();
    let local_size_for_chunk = local_size;
    let consumer: RcloneStdoutConsumer = Box::new(move |chunk: &[u8]| -> Result<(), String> {
        let mut count = received_for_chunk
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        *count = count.saturating_add(chunk.len() as u64);
        if *count > local_size_for_chunk {
            return Err("远端回下数据超过预期大小".to_owned());
        }
        drop(count);
        let mut hasher = digest_for_chunk
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        hasher.update(chunk);
        Ok(())
    });
    let cmd = vec![
        rclone.to_owned(),
        "cat".to_owned(),
        format!("{remote_dir}/{remote_rel}"),
        format!("--log-level={}", settings.rclone_log_level),
    ];
    let (rc, _, stderr) = run_cmd(
        &cmd,
        Some(settings.rclone_timeout_seconds as f64),
        cancel_event.clone(),
        None,
        Some(consumer),
    )
    .await;
    if rc != 0 {
        let err_lines: Vec<&str> = stderr
            .lines()
            .map(str::trim)
            .filter(|line| !line.is_empty())
            .collect();
        let detail = err_lines
            .last()
            .map(|line| (*line).to_owned())
            .unwrap_or_else(|| format!("cat exit={rc}"));
        return RemoteVerification {
            ok: false,
            reason: format!("远端回下校验未通过 ({detail})"),
            ..RemoteVerification::default()
        };
    }
    if *received
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        != local_size
    {
        return RemoteVerification {
            ok: false,
            reason: "远端回下大小不一致".to_owned(),
            ..RemoteVerification::default()
        };
    }
    let remote_hex = hex::encode(
        remote_digest
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
            .finalize(),
    );
    let path = local_path.to_path_buf();
    let cancel = cancel_event.clone();
    match tokio::task::spawn_blocking(move || hash_file(&path, "sha256", cancel.as_ref())).await {
        Ok(Ok(local_hex)) => {
            if local_hex.eq_ignore_ascii_case(&remote_hex) {
                RemoteVerification {
                    ok: true,
                    ..RemoteVerification::default()
                }
            } else {
                RemoteVerification {
                    ok: false,
                    reason: "远端回下校验内容不一致".to_owned(),
                    ..RemoteVerification::default()
                }
            }
        }
        Ok(Err(HashError::Cancelled)) => RemoteVerification {
            ok: false,
            reason: "已取消校验".to_owned(),
            ..RemoteVerification::default()
        },
        Ok(Err(_)) | Err(_) => RemoteVerification {
            ok: false,
            reason: "读取文件计算校验和失败".to_owned(),
            ..RemoteVerification::default()
        },
    }
}

#[allow(clippy::too_many_arguments)]
pub async fn verify_remote_file(
    rclone: &str,
    remote_dir: &str,
    download_dir: &Path,
    local_path: &Path,
    relative: &str,
    snapshot: FileSnapshot,
    settings: &RuntimeSettings,
    cancel_event: Option<CancelFlag>,
) -> bool {
    verify_remote_file_detailed(
        rclone,
        remote_dir,
        download_dir,
        local_path,
        relative,
        snapshot,
        settings,
        None,
        cancel_event,
        None,
    )
    .await
    .ok
}

fn create_upload_file_list(files: &[String], _directory: &Path) -> std::io::Result<PathBuf> {
    let random = hex_bytes();
    let path = std::env::temp_dir().join(format!("phdl_upload_{}.txt", hex::encode(random)));
    let mut file = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&path)?;
    let mut content = String::new();
    for relative in files {
        content.push_str(relative);
        content.push('\n');
    }
    std::io::Write::write_all(&mut file, content.as_bytes())?;
    file.flush()?;
    Ok(path)
}

async fn probe_single_remote(
    rclone: &str,
    remote: &str,
    base: &str,
    remotes_map: &[(String, String)],
    timeout: f64,
) -> (bool, String, String) {
    if !valid_remote_name(remote) || !valid_remote_path(base) {
        return (
            false,
            "rclone 远端名称或目标目录无效".to_owned(),
            String::new(),
        );
    }
    let Some((_, remote_type)) = remotes_map.iter().find(|(name, _)| name == remote) else {
        let available = if remotes_map.is_empty() {
            "无".to_owned()
        } else {
            remotes_map
                .iter()
                .map(|(name, _)| name.as_str())
                .collect::<Vec<_>>()
                .join(", ")
        };
        return (
            false,
            format!("未在 rclone.conf 找到远端 '{remote}'（当前可用: {available}）"),
            String::new(),
        );
    };
    let remote_type = remote_type.clone();
    let target = if base.is_empty() {
        format!("{remote}:")
    } else {
        format!("{remote}:{base}")
    };
    let lsd_cmd = vec![
        rclone.to_owned(),
        "lsd".to_owned(),
        target.clone(),
        "--max-depth".to_owned(),
        "1".to_owned(),
    ];
    let (rc3, _, err3) = run_cmd(&lsd_cmd, Some(timeout), None, None, None).await;
    if rc3 == 0 {
        return (true, target, remote_type);
    }
    let mut err3_text = err3.trim().to_owned();
    if !base.is_empty()
        && (err3_text.to_lowercase().contains("directory not found")
            || err3_text.to_lowercase().contains("not found"))
    {
        let root_cmd = vec![
            rclone.to_owned(),
            "lsd".to_owned(),
            format!("{remote}:"),
            "--max-depth".to_owned(),
            "1".to_owned(),
        ];
        let (rc_root, _, err_root) = run_cmd(&root_cmd, Some(timeout), None, None, None).await;
        if rc_root == 0 {
            return (
                true,
                format!("{remote}:（{base} 目录将在首次上传时自动创建）"),
                remote_type,
            );
        }
        let root_text = err_root.trim().to_owned();
        if !root_text.is_empty() {
            err3_text = root_text;
        }
    }
    let detail = if err3_text.is_empty() {
        format!("exit={rc3}")
    } else {
        err3_text
    };
    (
        false,
        format!("远端目录 '{target}' 访问失败: {detail}"),
        remote_type,
    )
}

pub async fn test_rclone_remotes(
    settings: &RuntimeSettings,
) -> (bool, String, Vec<RcloneTestItem>) {
    let rclone = {
        let value = settings.rclone_bin.trim();
        if value.is_empty() {
            "rclone".to_owned()
        } else {
            value.to_owned()
        }
    };
    let short_timeout = settings.rclone_timeout_seconds.min(60) as f64;
    let version_cmd = vec![rclone.clone(), "version".to_owned()];
    let (rc, out, err) = run_cmd(&version_cmd, Some(short_timeout), None, None, None).await;
    if rc != 0 {
        let detail = if err.trim().is_empty() {
            format!("exit={rc}")
        } else {
            err.trim().to_owned()
        };
        return (false, format!("rclone 不可用: {detail}"), Vec::new());
    }
    let chain = settings.rclone_remote_chain();
    if chain.is_empty() {
        return (false, "未配置 rclone remote 名称".to_owned(), Vec::new());
    }
    let list_cmd = vec![
        rclone.clone(),
        "listremotes".to_owned(),
        "--long".to_owned(),
    ];
    let (rc2, out2, err2) = run_cmd(&list_cmd, Some(short_timeout), None, None, None).await;
    let remotes_map: Vec<(String, String)> = if rc2 == 0 {
        parse_listremotes_long(&out2)
    } else {
        let fb_cmd = vec![rclone.clone(), "listremotes".to_owned()];
        let (rc2_fb, out2_fb, err2_fb) =
            run_cmd(&fb_cmd, Some(short_timeout), None, None, None).await;
        if rc2_fb != 0 {
            let detail = if !err2_fb.trim().is_empty() {
                err2_fb.trim().to_owned()
            } else {
                err2.trim().to_owned()
            };
            return (
                false,
                format!("读取 rclone remotes 失败: {detail}"),
                Vec::new(),
            );
        }
        out2_fb
            .lines()
            .filter_map(|line| {
                let name = line.trim().trim_end_matches(':').to_owned();
                (!name.is_empty()).then_some((name, String::new()))
            })
            .collect()
    };
    let base = settings
        .rclone_remote_base_dir
        .trim()
        .trim_matches('/')
        .to_owned();
    let ver_line = out
        .lines()
        .next()
        .map(|line| line.trim().to_owned())
        .filter(|line| !line.is_empty())
        .unwrap_or_else(|| "rclone ok".to_owned());
    let mut results = Vec::new();
    for remote in &chain {
        let (ok, detail, rtype) =
            probe_single_remote(&rclone, remote, &base, &remotes_map, short_timeout).await;
        results.push(RcloneTestItem {
            remote: remote.clone(),
            remote_type: rtype,
            ok,
            message: detail,
        });
    }
    if chain.len() == 1 {
        let r0 = &results[0];
        if !r0.ok {
            return (false, r0.message.clone(), results);
        }
        let type_tag = if r0.remote_type.is_empty() {
            String::new()
        } else {
            format!(", type={}", r0.remote_type)
        };
        return (
            true,
            format!("连接成功 ({ver_line}{type_tag} -> {})", r0.message),
            results,
        );
    }
    let ok_items: Vec<&RcloneTestItem> = results.iter().filter(|item| item.ok).collect();
    let fail_items: Vec<&RcloneTestItem> = results.iter().filter(|item| !item.ok).collect();
    if fail_items.is_empty() {
        let labels: Vec<String> = ok_items
            .iter()
            .map(|item| {
                if item.remote_type.is_empty() {
                    item.remote.clone()
                } else {
                    format!("{}({})", item.remote, item.remote_type)
                }
            })
            .collect();
        return (
            true,
            format!(
                "连接成功 ({ver_line}) · 全部 {} 个远端可用: {}",
                chain.len(),
                labels.join(" → ")
            ),
            results,
        );
    }
    let fail_desc = fail_items
        .iter()
        .map(|item| format!("{}: {}", item.remote, item.message))
        .collect::<Vec<_>>()
        .join("；");
    (
        false,
        format!(
            "部分远端连接失败（可用 {}/{}）：{fail_desc}",
            ok_items.len(),
            chain.len()
        ),
        results,
    )
}

pub async fn test_rclone_connection(settings: &RuntimeSettings) -> (bool, String) {
    let (ok, message, _) = test_rclone_remotes(settings).await;
    (ok, message)
}

#[derive(Clone)]
struct UploadEntry {
    viewkey: String,
    path: PathBuf,
    relative: String,
    remote_rel: String,
    snapshot: FileSnapshot,
}

#[derive(Clone)]
pub struct UploadBatchOptions {
    pub expected_sizes: HashMap<String, u64>,
    pub session_cache: Option<UploadSessionCache>,
    pub on_progress: Option<UploadProgressCallback>,
    pub on_file_verified: Option<UploadVerifiedCallback>,
    pub remote_names_by_viewkey: Option<HashMap<String, String>>,
    pub site: String,
}

impl Default for UploadBatchOptions {
    fn default() -> Self {
        Self {
            expected_sizes: HashMap::new(),
            session_cache: None,
            on_progress: None,
            on_file_verified: None,
            remote_names_by_viewkey: None,
            site: "pornhub".to_owned(),
        }
    }
}

#[derive(Clone)]
struct HandlerState {
    active_progress: HashMap<String, (u64, u64)>,
    speed_windows: HashMap<String, VecDeque<(f64, u64)>>,
    last_speeds: HashMap<String, f64>,
}

struct HandlerInner {
    by_relative: HashMap<String, (String, u64)>,
    by_name: HashMap<String, (String, u64)>,
    sole_entry: Option<(String, u64)>,
    copy_started: Instant,
    state: Mutex<HandlerState>,
    errors: Arc<Mutex<VecDeque<String>>>,
    transferred: Arc<Mutex<HashSet<String>>>,
    on_progress: Option<UploadProgressCallback>,
    cancel_event: Option<CancelFlag>,
}

#[derive(Clone)]
struct BatchStderrHandler {
    inner: Arc<HandlerInner>,
}

fn truncate_chars(text: &str, limit: usize) -> String {
    text.chars().take(limit).collect()
}

fn push_error(errors: &Arc<Mutex<VecDeque<String>>>, text: &str) {
    let mut guard = errors
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    guard.push_back(truncate_chars(text, 4096));
    while guard.len() > 32 {
        guard.pop_front();
    }
}

impl BatchStderrHandler {
    fn new(
        subset: &[UploadEntry],
        errors: Arc<Mutex<VecDeque<String>>>,
        transferred: Arc<Mutex<HashSet<String>>>,
        on_progress: Option<UploadProgressCallback>,
        cancel_event: Option<CancelFlag>,
    ) -> Self {
        let mut by_relative = HashMap::new();
        let mut by_name = HashMap::new();
        for entry in subset {
            by_relative.insert(
                entry.relative.clone(),
                (entry.viewkey.clone(), entry.snapshot.st_size),
            );
            by_relative.insert(
                entry.remote_rel.clone(),
                (entry.viewkey.clone(), entry.snapshot.st_size),
            );
            if let Some(name) = Path::new(&entry.relative).file_name() {
                by_name.insert(
                    name.to_string_lossy().into_owned(),
                    (entry.viewkey.clone(), entry.snapshot.st_size),
                );
            }
            if let Some(name) = Path::new(&entry.remote_rel).file_name() {
                by_name.insert(
                    name.to_string_lossy().into_owned(),
                    (entry.viewkey.clone(), entry.snapshot.st_size),
                );
            }
        }
        let sole_entry = if subset.len() == 1 {
            subset
                .first()
                .map(|entry| (entry.viewkey.clone(), entry.snapshot.st_size))
        } else {
            None
        };
        Self {
            inner: Arc::new(HandlerInner {
                by_relative,
                by_name,
                sole_entry,
                copy_started: Instant::now(),
                state: Mutex::new(HandlerState {
                    active_progress: HashMap::new(),
                    speed_windows: HashMap::new(),
                    last_speeds: HashMap::new(),
                }),
                errors,
                transferred,
                on_progress,
                cancel_event,
            }),
        }
    }

    fn callback(&self) -> RcloneStderrCallback {
        let handler = self.clone();
        Arc::new(move |line: &str| handler.on_line(line))
    }

    fn smoothed_speed(
        &self,
        state: &mut HandlerState,
        vk_key: &str,
        sent_bytes: u64,
        raw_speed: Option<f64>,
        avg_speed: Option<f64>,
        per_item_fallback: f64,
    ) -> f64 {
        if sent_bytes == 0 {
            state.last_speeds.insert(vk_key.to_owned(), 0.0);
            return 0.0;
        }
        let reported = avg_speed
            .filter(|value| *value > 0.0)
            .or_else(|| raw_speed.filter(|value| *value > 0.0))
            .unwrap_or_else(|| per_item_fallback.max(0.0));
        let now = self.inner.copy_started.elapsed().as_secs_f64();
        let window = state
            .speed_windows
            .entry(vk_key.to_owned())
            .or_insert_with(|| {
                let start_ts = if self.inner.sole_entry.is_some() {
                    0.0
                } else {
                    now
                };
                VecDeque::from([(start_ts, 0u64)])
            });
        if sent_bytes >= window.back().map(|(_, bytes)| *bytes).unwrap_or(0) {
            let replace_back =
                window.len() > 1 && window.back().is_some_and(|(ts, _)| (now - *ts) < 0.15);
            if replace_back {
                if let Some(back) = window.back_mut() {
                    back.0 = now;
                    back.1 = sent_bytes;
                }
            } else {
                window.push_back((now, sent_bytes));
            }
        }
        let cutoff = now - UPLOAD_SPEED_WINDOW_SECONDS;
        while window.len() > 2 && window.get(1).is_some_and(|(ts, _)| *ts <= cutoff) {
            window.pop_front();
        }
        let (oldest_ts, oldest_bytes) = window.front().copied().unwrap_or((now, sent_bytes));
        let delta_bytes = sent_bytes.saturating_sub(oldest_bytes);
        let span = UPLOAD_SPEED_MIN_SPAN_SECONDS.max(now - oldest_ts);
        let window_speed = delta_bytes as f64 / span;
        let mut candidate = if reported > 0.0 {
            reported.min(window_speed)
        } else {
            window_speed
        };
        if let Some(prev) = state.last_speeds.get(vk_key).copied()
            && prev > 0.0
        {
            let alpha = if candidate > prev { 0.35 } else { 0.6 };
            candidate = alpha * candidate + (1.0 - alpha) * prev;
        }
        state.last_speeds.insert(vk_key.to_owned(), candidate);
        candidate
    }

    fn on_line(&self, line: &str) {
        let Some(parsed) = parse_rclone_json_line(line) else {
            let text = line.trim();
            if !text.is_empty() {
                push_error(&self.inner.errors, text);
            }
            return;
        };
        let level = parsed
            .get("level")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_lowercase();
        let message = parsed
            .get("msg")
            .map(|value| match value {
                Value::String(text) => text.trim().to_owned(),
                Value::Null => String::new(),
                other => other.to_string(),
            })
            .unwrap_or_default();
        let mut events: Vec<(String, u64, u64, f64, &'static str)> = Vec::new();
        if level == "info"
            && (message.to_lowercase().starts_with("copied (")
                || message.to_lowercase().starts_with("multi-thread copied ("))
        {
            let name = match parsed.get("object") {
                Some(Value::String(text)) => text.clone(),
                Some(Value::Null) | None => String::new(),
                Some(other) => other.to_string(),
            };
            let normalized_name = name.replace('\\', "/");
            let mut matched = self
                .inner
                .by_relative
                .get(&name)
                .or_else(|| self.inner.by_relative.get(&normalized_name))
                .cloned();
            if matched.is_none() && self.inner.sole_entry.is_some() {
                let base_name = Path::new(&name)
                    .file_name()
                    .map(|value| value.to_string_lossy().into_owned())
                    .unwrap_or_else(|| name.clone());
                matched = self
                    .inner
                    .by_name
                    .get(&name)
                    .or_else(|| self.inner.by_name.get(&base_name))
                    .cloned();
            }
            if let Some((vk_matched, matched_size)) = matched {
                let size_matches = match parsed.get("size") {
                    None => true,
                    Some(Value::Number(number)) => {
                        number.as_u64() == Some(matched_size)
                            || number.as_f64() == Some(matched_size as f64)
                    }
                    Some(_) => false,
                };
                if size_matches {
                    self.inner
                        .transferred
                        .lock()
                        .unwrap_or_else(|poisoned| poisoned.into_inner())
                        .insert(vk_matched.clone());
                    if self.inner.on_progress.is_some() {
                        let mut state = self
                            .inner
                            .state
                            .lock()
                            .unwrap_or_else(|poisoned| poisoned.into_inner());
                        if let Some((_, done_total)) = state.active_progress.remove(&vk_matched) {
                            state.speed_windows.remove(&vk_matched);
                            state.last_speeds.remove(&vk_matched);
                            events.push((vk_matched, done_total, done_total, 0.0, "uploading"));
                        }
                    }
                }
            }
        }
        if matches!(level.as_str(), "error" | "critical" | "fatal" | "warning") {
            let err_field = parsed
                .get("error")
                .map(|value| match value {
                    Value::String(text) => text.trim().to_owned(),
                    Value::Null => String::new(),
                    other => other.to_string(),
                })
                .unwrap_or_default();
            if !message.is_empty() {
                push_error(&self.inner.errors, &message);
            }
            if !err_field.is_empty() && !message.contains(&err_field) {
                push_error(&self.inner.errors, &err_field);
            }
        }
        if self.inner.on_progress.is_some()
            && let Some(stats) = parsed.get("stats").and_then(Value::as_object)
        {
            let transferring = stats.get("transferring");
            let transferring_list: &[Value] = match transferring {
                Some(Value::Array(items)) => items.as_slice(),
                _ => &[],
            };
            if !transferring_list.is_empty() {
                let fallback_speed = positive_float(stats.get("speed"));
                let per_item_fallback = fallback_speed / transferring_list.len().max(1) as f64;
                let mut seen_vks: HashSet<String> = HashSet::new();
                let mut state = self
                    .inner
                    .state
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                let transferred = self
                    .inner
                    .transferred
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner())
                    .clone();
                for item in transferring_list {
                    let Some(item_obj) = item.as_object() else {
                        continue;
                    };
                    let name = item_obj
                        .get("name")
                        .map(|value| match value {
                            Value::String(text) => text.trim().to_owned(),
                            Value::Null => String::new(),
                            other => other.to_string(),
                        })
                        .unwrap_or_default();
                    let base_name = Path::new(&name)
                        .file_name()
                        .map(|value| value.to_string_lossy().into_owned())
                        .unwrap_or_else(|| name.clone());
                    let matched = self
                        .inner
                        .by_relative
                        .get(&name)
                        .or_else(|| self.inner.by_name.get(&base_name))
                        .cloned()
                        .or_else(|| self.inner.sole_entry.clone());
                    let Some((vk_m, local_total)) = matched else {
                        continue;
                    };
                    if transferred.contains(&vk_m) {
                        continue;
                    }
                    seen_vks.insert(vk_m.clone());
                    let raw_total = item_obj.get("size");
                    let total = raw_total
                        .and_then(|value| value_as_f64(Some(value)))
                        .filter(|value| *value > 0.0)
                        .map(|value| value as u64)
                        .unwrap_or(local_total);
                    let raw_bytes = item_obj.get("bytes");
                    let mut sent = raw_bytes
                        .and_then(|value| value_as_f64(Some(value)))
                        .filter(|value| *value >= 0.0)
                        .map(|value| value as u64)
                        .unwrap_or(0);
                    if total > 0 {
                        sent = sent.min(total);
                    }
                    let speed = self.smoothed_speed(
                        &mut state,
                        &vk_m,
                        sent,
                        item_obj
                            .get("speed")
                            .and_then(|value| value_as_f64(Some(value))),
                        item_obj
                            .get("speedAvg")
                            .and_then(|value| value_as_f64(Some(value))),
                        per_item_fallback,
                    );
                    state.active_progress.insert(vk_m.clone(), (sent, total));
                    events.push((vk_m, sent, total, speed, "uploading"));
                }
                let finished: Vec<String> = state
                    .active_progress
                    .keys()
                    .filter(|key| !seen_vks.contains(*key))
                    .cloned()
                    .collect();
                for finished_vk in finished {
                    if let Some((_, done_total)) = state.active_progress.remove(&finished_vk) {
                        state.speed_windows.remove(&finished_vk);
                        state.last_speeds.remove(&finished_vk);
                        events.push((finished_vk, done_total, done_total, 0.0, "uploading"));
                    }
                }
            } else if let Some((vk_m, local_total)) = self.inner.sole_entry.clone() {
                if self
                    .inner
                    .transferred
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner())
                    .contains(&vk_m)
                {
                    // Mirror Python's early return after Copied confirmation.
                    return;
                }
                let raw_bytes = stats.get("bytes");
                if let Some(bytes_value) = raw_bytes.and_then(|value| value_as_f64(Some(value)))
                    && bytes_value > 0.0
                {
                    let mut state = self
                        .inner
                        .state
                        .lock()
                        .unwrap_or_else(|poisoned| poisoned.into_inner());
                    let bytes = bytes_value as u64;
                    let sent = if local_total > 0 {
                        bytes.min(local_total)
                    } else {
                        bytes
                    };
                    let speed = self.smoothed_speed(
                        &mut state,
                        &vk_m,
                        sent,
                        stats
                            .get("speed")
                            .and_then(|value| value_as_f64(Some(value))),
                        None,
                        0.0,
                    );
                    state
                        .active_progress
                        .insert(vk_m.clone(), (sent, local_total));
                    events.push((vk_m, sent, local_total, speed, "uploading"));
                }
            } else {
                let mut state = self
                    .inner
                    .state
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                let finished: Vec<String> = state.active_progress.keys().cloned().collect();
                for finished_vk in finished {
                    if let Some((_, done_total)) = state.active_progress.remove(&finished_vk) {
                        state.speed_windows.remove(&finished_vk);
                        state.last_speeds.remove(&finished_vk);
                        events.push((finished_vk, done_total, done_total, 0.0, "uploading"));
                    }
                }
            }
        }
        // Drop all handler state locks before invoking user progress callbacks.
        if let Some(callback) = self.inner.on_progress.as_ref() {
            for (vk, sent, total, speed, phase) in events {
                callback(&vk, sent, total, speed, phase);
            }
        }
    }

    fn flush_remaining(&self) {
        let Some(callback) = self.inner.on_progress.clone() else {
            let mut state = self
                .inner
                .state
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            state.active_progress.clear();
            state.speed_windows.clear();
            state.last_speeds.clear();
            return;
        };
        if self
            .inner
            .cancel_event
            .as_ref()
            .is_some_and(|flag| flag.is_cancelled())
        {
            let mut state = self
                .inner
                .state
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            state.active_progress.clear();
            state.speed_windows.clear();
            state.last_speeds.clear();
            return;
        }
        let mut events = Vec::new();
        {
            let mut state = self
                .inner
                .state
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            let transferred = self
                .inner
                .transferred
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .clone();
            let remaining: Vec<String> = state.active_progress.keys().cloned().collect();
            for rem_vk in remaining {
                if let Some((last_sent, last_total)) = state.active_progress.remove(&rem_vk) {
                    state.speed_windows.remove(&rem_vk);
                    state.last_speeds.remove(&rem_vk);
                    let sent_val = if transferred.contains(&rem_vk) {
                        last_total
                    } else {
                        last_sent
                    };
                    events.push((rem_vk, sent_val, last_total));
                }
            }
        }
        for (vk, sent, total) in events {
            callback(&vk, sent, total, 0.0, "uploading");
        }
    }
}

struct CopyOutcome {
    rc: i32,
    error: String,
    fatal: String,
    transferred: HashSet<String>,
}

#[allow(clippy::too_many_arguments)]
async fn run_copy(
    cmd: Vec<String>,
    subset: Vec<UploadEntry>,
    rclone: &str,
    remote_dir: &str,
    remote_type: Option<&str>,
    settings: &RuntimeSettings,
    cancel_event: Option<CancelFlag>,
    budget: Option<&UploadBudget>,
    remote_options: &HashMap<String, String>,
    on_progress: Option<UploadProgressCallback>,
    prehash: &Arc<PrehashManager>,
    prehash_algo: Option<&str>,
    inline_trust_eligible: bool,
) -> CopyOutcome {
    let _ = rclone;
    let _ = remote_dir;
    let errors: Arc<Mutex<VecDeque<String>>> = Arc::new(Mutex::new(VecDeque::new()));
    let transferred: Arc<Mutex<HashSet<String>>> = Arc::new(Mutex::new(HashSet::new()));
    let handler = BatchStderrHandler::new(
        &subset,
        errors.clone(),
        transferred.clone(),
        on_progress.clone(),
        cancel_event.clone(),
    );
    let waited_for_budget = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let mut granted = subset.len();
    let mut guard: Option<UploadBudgetGuard> = None;
    let mut cmd = cmd;
    if let Some(budget) = budget {
        let plan = plan_copy_budget(
            &cmd,
            remote_type,
            remote_options,
            subset.len(),
            subset
                .iter()
                .map(|entry| entry.snapshot.st_size)
                .max()
                .unwrap_or(0),
            budget.max_bytes(),
        );
        if let Some(message) = plan.adjustment_message() {
            if plan.over_budget {
                tracing::warn!("{message}");
            } else {
                tracing::info!("{message}");
            }
        }
        // rclone keeps the last value of a repeated flag, so append the
        // budget-capped concurrency after any configured or extra-flag value.
        if (plan.downgraded || plan.over_budget)
            && let Some(flag) = plan.concurrency_flag
        {
            cmd.push(format!("{flag}={}", plan.effective_chunk_concurrency));
        }
        let requested_bytes = (plan.transfers, plan.bytes_per_file);
        let waited_clone = waited_for_budget.clone();
        let progress_clone = on_progress.clone();
        let subset_for_wait: Vec<(String, u64)> = subset
            .iter()
            .map(|entry| (entry.viewkey.clone(), entry.snapshot.st_size))
            .collect();
        let on_wait: Box<dyn FnOnce() + Send> = Box::new(move || {
            waited_clone.store(true, std::sync::atomic::Ordering::SeqCst);
            if let Some(callback) = progress_clone.as_ref() {
                for (vk, total) in &subset_for_wait {
                    callback(vk, 0, *total, 0.0, "queued");
                }
            }
        });
        match budget
            .reserve(
                requested_bytes.0,
                requested_bytes.1,
                cancel_event.clone(),
                Some(on_wait),
            )
            .await
        {
            Ok(reservation) => {
                granted = reservation.granted();
                guard = Some(reservation);
            }
            Err(_) => {
                handler.flush_remaining();
                return CopyOutcome {
                    rc: 130,
                    error: "rclone 执行已取消".to_owned(),
                    fatal: String::new(),
                    transferred: HashSet::new(),
                };
            }
        }
        if waited_for_budget.load(std::sync::atomic::Ordering::SeqCst)
            && let Some(callback) = on_progress.as_ref()
        {
            for entry in &subset {
                callback(&entry.viewkey, 0, entry.snapshot.st_size, 0.0, "uploading");
            }
        }
    }
    if prehash_algo.is_some() && !inline_trust_eligible {
        for entry in &subset {
            let _ = prehash.ensure(&entry.viewkey, entry);
        }
    }
    if budget.is_some() {
        cmd.push(format!("--transfers={granted}"));
    }
    let (rc, _stdout, stderr) = run_cmd(
        &cmd,
        Some(settings.rclone_timeout_seconds as f64),
        cancel_event.clone(),
        Some(handler.callback()),
        None,
    )
    .await;
    drop(guard);
    for line in stderr.lines() {
        if parse_rclone_json_line(line).is_some() {
            handler.on_line(line);
        }
    }
    handler.flush_remaining();
    let transferred_set = transferred
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .clone();
    if rc == 0 {
        return CopyOutcome {
            rc,
            error: String::new(),
            fatal: String::new(),
            transferred: transferred_set,
        };
    }
    let mut error_lines: Vec<String> = errors
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .iter()
        .cloned()
        .collect();
    error_lines.extend(stderr.lines().map(str::to_owned));
    let action = cmd.get(1).map(String::as_str).unwrap_or("copy");
    let (error, fatal) = summarize_rclone_error(&error_lines, rc, remote_type, action);
    CopyOutcome {
        rc,
        error,
        fatal,
        transferred: transferred_set,
    }
}

#[allow(clippy::too_many_arguments)]
async fn verify_entry(
    entry: &UploadEntry,
    rclone: &str,
    remote_dir: &str,
    root: &Path,
    settings: &RuntimeSettings,
    transfer_sem: &Arc<Semaphore>,
    cancel_event: Option<&CancelFlag>,
    prehash: &Arc<PrehashManager>,
    _copy_opts: &[String],
    _copy_timeout: f64,
    budget: Option<&UploadBudget>,
    remote_type: Option<&str>,
    remote_options: &HashMap<String, String>,
    on_progress: Option<&UploadProgressCallback>,
    transferred_ok: bool,
    inline_ok: bool,
    partial_same_name: bool,
) -> (bool, String, String, String) {
    if cancel_event
        .as_ref()
        .is_some_and(|flag| flag.is_cancelled())
    {
        return (false, String::new(), String::new(), String::new());
    }
    let current_snapshot = {
        let path = entry.path.clone();
        tokio::task::spawn_blocking(move || file_snapshot(&path))
            .await
            .ok()
            .flatten()
    };
    if current_snapshot != Some(entry.snapshot) {
        return (
            false,
            String::new(),
            "本地文件在上传期间发生变化，已保留本地文件".to_owned(),
            String::new(),
        );
    }
    let remote_path = format!("{remote_dir}/{}", entry.remote_rel);
    if inline_ok {
        let snapshot_now = {
            let path = entry.path.clone();
            tokio::task::spawn_blocking(move || file_snapshot(&path))
                .await
                .ok()
                .flatten()
        };
        if snapshot_now == Some(entry.snapshot)
            && !cancel_event
                .as_ref()
                .is_some_and(|flag| flag.is_cancelled())
        {
            return (true, remote_path, String::new(), String::new());
        }
        return (
            false,
            String::new(),
            "本地文件在上传期间发生变化，已保留本地文件".to_owned(),
            String::new(),
        );
    }
    if let Some(callback) = on_progress {
        callback(
            &entry.viewkey,
            entry.snapshot.st_size,
            entry.snapshot.st_size,
            0.0,
            "verifying",
        );
    }
    let prehash_pair = prehash.ensure(&entry.viewkey, entry);
    let mut verification = verify_remote_file_detailed(
        rclone,
        remote_dir,
        root,
        &entry.path,
        &entry.relative,
        entry.snapshot,
        settings,
        Some(&entry.remote_rel),
        cancel_event.cloned(),
        prehash_pair.clone(),
    )
    .await;
    let mut transferred = transferred_ok;
    let mut fatal_err = String::new();
    let unconfirmed_skip = verification.size_only && !transferred && !partial_same_name;
    if (verification.hash_mismatch || unconfirmed_skip) && {
        let path = entry.path.clone();
        tokio::task::spawn_blocking(move || file_snapshot(&path))
            .await
            .ok()
            .flatten()
    } == Some(entry.snapshot)
    {
        let Some(_permit) = upload_permit(transfer_sem, cancel_event).await else {
            return (false, String::new(), "上传已取消".to_owned(), String::new());
        };
        let forced_opts =
            build_rclone_copy_opts(settings, remote_type, on_progress.is_some(), true);
        let cmd = copyto_cmd(rclone, entry, remote_dir, &forced_opts);
        let outcome = run_copy(
            cmd,
            vec![entry.clone()],
            rclone,
            remote_dir,
            remote_type,
            settings,
            cancel_event.cloned(),
            budget,
            remote_options,
            on_progress.cloned(),
            prehash,
            None,
            false,
        )
        .await;
        fatal_err = outcome.fatal.clone();
        if outcome.rc == 0 {
            transferred = outcome.transferred.contains(&entry.viewkey);
            verification = verify_remote_file_detailed(
                rclone,
                remote_dir,
                root,
                &entry.path,
                &entry.relative,
                entry.snapshot,
                settings,
                Some(&entry.remote_rel),
                cancel_event.cloned(),
                prehash_pair,
            )
            .await;
        } else {
            verification = RemoteVerification {
                ok: false,
                reason: if outcome.error.is_empty() {
                    verification.reason
                } else {
                    outcome.error
                },
                ..RemoteVerification::default()
            };
        }
    }
    let verified = verification.ok && (!verification.size_only || transferred);
    let snapshot_now = {
        let path = entry.path.clone();
        tokio::task::spawn_blocking(move || file_snapshot(&path))
            .await
            .ok()
            .flatten()
    };
    if verified
        && snapshot_now == Some(entry.snapshot)
        && !cancel_event
            .as_ref()
            .is_some_and(|flag| flag.is_cancelled())
    {
        return (true, remote_path, String::new(), fatal_err);
    }
    let reason = if !verification.reason.is_empty() {
        verification.reason
    } else if verification.size_only && !transferred {
        "远端仅通过大小校验，未确认本次传输".to_owned()
    } else {
        String::new()
    };
    (false, String::new(), reason, fatal_err)
}

fn copyto_cmd(
    rclone: &str,
    entry: &UploadEntry,
    remote_dir: &str,
    options: &[String],
) -> Vec<String> {
    let mut cmd = vec![
        rclone.to_owned(),
        "copyto".to_owned(),
        entry.path.to_string_lossy().into_owned(),
        format!("{remote_dir}/{}", entry.remote_rel),
    ];
    cmd.extend(options.iter().cloned());
    cmd
}

async fn upload_permit<'a>(
    semaphore: &'a Semaphore,
    cancel: Option<&CancelFlag>,
) -> Option<tokio::sync::SemaphorePermit<'a>> {
    let Some(cancel) = cancel else {
        return semaphore.acquire().await.ok();
    };
    tokio::select! {
        biased;
        _ = cancel.cancelled() => None,
        permit = semaphore.acquire() => permit.ok(),
    }
}

#[allow(clippy::too_many_arguments)]
async fn verify_and_notify(
    entry: &UploadEntry,
    rclone: &str,
    remote_dir: &str,
    root: &Path,
    settings: &RuntimeSettings,
    transfer_sem: &Arc<Semaphore>,
    verify_sem: &Arc<Semaphore>,
    cancel_event: Option<&CancelFlag>,
    prehash: &Arc<PrehashManager>,
    copy_opts: &[String],
    copy_timeout: f64,
    budget: Option<&UploadBudget>,
    remote_type: Option<&str>,
    remote_options: &HashMap<String, String>,
    on_progress: Option<&UploadProgressCallback>,
    on_file_verified: Option<&UploadVerifiedCallback>,
    transferred_ok: bool,
    inline_ok: bool,
    partial_same_name: bool,
) -> (bool, String, String, String) {
    let Some(permit) = upload_permit(verify_sem, cancel_event).await else {
        return (false, String::new(), "校验已取消".to_owned(), String::new());
    };
    let (ok, remote_path, reason, fatal_err) = verify_entry(
        entry,
        rclone,
        remote_dir,
        root,
        settings,
        transfer_sem,
        cancel_event,
        prehash,
        copy_opts,
        copy_timeout,
        budget,
        remote_type,
        remote_options,
        on_progress,
        transferred_ok,
        inline_ok,
        partial_same_name,
    )
    .await;
    drop(permit);
    if ok
        && let Some(callback) = on_file_verified
        && !cancel_event
            .as_ref()
            .is_some_and(|flag| flag.is_cancelled())
    {
        callback(&entry.viewkey, entry.snapshot, &remote_path, remote_dir).await;
    }
    (ok, remote_path, reason, fatal_err)
}

pub async fn upload_file_batch(
    download_dir: &Path,
    uploader_folder: &str,
    files_by_viewkey: &[(String, PathBuf)],
    settings: &RuntimeSettings,
    cancel_event: Option<CancelFlag>,
    options: &UploadBatchOptions,
) -> UploadBatchResult {
    let remote_dir = match build_remote_dir(settings, uploader_folder, &options.site) {
        Ok(dir) => dir,
        Err(message) => {
            return UploadBatchResult {
                failed_viewkeys: files_by_viewkey.iter().map(|(vk, _)| vk.clone()).collect(),
                error: message,
                ..UploadBatchResult::default()
            };
        }
    };
    let mut result = UploadBatchResult {
        remote_dir: remote_dir.clone(),
        ..UploadBatchResult::default()
    };
    if files_by_viewkey.is_empty() {
        return result;
    }
    let root = match tokio::fs::canonicalize(download_dir).await {
        Ok(path) => path,
        Err(error) => {
            result.failed_viewkeys = files_by_viewkey.iter().map(|(vk, _)| vk.clone()).collect();
            result.error = format!("文件读写失败: {error}");
            return result;
        }
    };
    let mut entries: Vec<UploadEntry> = Vec::new();
    for (vk, path) in files_by_viewkey {
        let path_clone = path.clone();
        let root_clone = root.clone();
        let min_size = settings.min_file_size_bytes.max(0) as u64;
        let expected = options.expected_sizes.get(vk).copied();
        let resolved = tokio::task::spawn_blocking(move || -> Option<(String, FileSnapshot)> {
            let resolved = std::fs::canonicalize(&path_clone).ok()?;
            let relative_path = resolved.strip_prefix(&root_clone).ok()?;
            let relative = relative_path
                .components()
                .map(|component| component.as_os_str().to_string_lossy())
                .collect::<Vec<_>>()
                .join("/");
            let snapshot = file_snapshot(&path_clone)?;
            if relative.contains('\n')
                || relative.contains('\r')
                || expected.is_some_and(|size| size != snapshot.st_size)
                || !is_valid_video_file(&path_clone, min_size, expected)
                || file_snapshot(&path_clone) != Some(snapshot)
            {
                return None;
            }
            Some((relative, snapshot))
        })
        .await
        .ok()
        .flatten();
        let Some((relative, snapshot)) = resolved else {
            result.failed_viewkeys.push(vk.clone());
            continue;
        };
        let custom_name = options
            .remote_names_by_viewkey
            .as_ref()
            .and_then(|map| map.get(vk))
            .map(String::as_str);
        let remote_rel = resolve_upload_remote_rel(&relative, custom_name);
        entries.push(UploadEntry {
            viewkey: vk.clone(),
            path: path.clone(),
            relative,
            remote_rel,
            snapshot,
        });
    }
    if entries.is_empty() {
        result.error = "没有可上传且完整的本地文件".to_owned();
        return result;
    }
    let mut paths_by_key: HashMap<String, Vec<String>> = HashMap::new();
    for entry in &entries {
        paths_by_key
            .entry(normalize_remote_path_key(&entry.remote_rel))
            .or_default()
            .push(entry.viewkey.clone());
    }
    let mut conflict_keys: HashSet<String> = HashSet::new();
    let mut conflict_paths: Vec<String> = Vec::new();
    for (path_key, viewkeys) in &paths_by_key {
        let distinct: HashSet<&str> = viewkeys.iter().map(String::as_str).collect();
        if distinct.len() > 1 {
            conflict_paths.push(path_key.clone());
            conflict_keys.extend(viewkeys.iter().cloned());
        }
    }
    if !conflict_keys.is_empty() {
        conflict_paths.sort();
        let keys: Vec<String> = entries
            .iter()
            .filter(|entry| conflict_keys.contains(&entry.viewkey))
            .map(|entry| entry.viewkey.clone())
            .collect();
        result.failed_viewkeys.extend(keys);
        result.error = format!(
            "远端路径冲突: 不同视频映射到同一路径（{}），已拒绝覆盖并保留本地文件",
            conflict_paths.join(", ")
        );
        entries.retain(|entry| !conflict_keys.contains(&entry.viewkey));
        if entries.is_empty() {
            return result;
        }
    }
    let rclone = {
        let value = settings.rclone_bin.trim();
        if value.is_empty() {
            "rclone".to_owned()
        } else {
            value.to_owned()
        }
    };
    let remote_name = remote_dir
        .split_once(':')
        .map(|(name, _)| name)
        .unwrap_or("")
        .to_owned();
    let remote_key = remote_name.to_lowercase();
    let cache = options
        .session_cache
        .clone()
        .unwrap_or_else(|| UploadSessionCache::with_cancel_event(cancel_event.clone()));
    let budget = cache.budget();
    let remote_type = match cache
        .initialize_remote_type(&remote_key, settings, cancel_event.clone())
        .await
    {
        Ok(kind) => kind,
        Err(_) => {
            result.failed_viewkeys = entries.iter().map(|entry| entry.viewkey.clone()).collect();
            result.error = "rclone 执行已取消".to_owned();
            return result;
        }
    };
    let mut remote_options: HashMap<String, String> = HashMap::new();
    if budget.is_some()
        && remote_type.as_deref().is_some_and(|kind| {
            CHUNK_SIZE_DEFAULTS.iter().any(|(name, _)| *name == kind) && kind != "pikpak"
        })
    {
        match cache
            .initialize_buffer_options(&rclone, &remote_name, &remote_key, cancel_event.clone())
            .await
        {
            Ok(options) => remote_options = options,
            Err(_) => {
                result.failed_viewkeys =
                    entries.iter().map(|entry| entry.viewkey.clone()).collect();
                result.error = "rclone 执行已取消".to_owned();
                return result;
            }
        }
    }
    match cache
        .initialize_mkdir(&rclone, &remote_dir, settings, cancel_event.clone())
        .await
    {
        Ok((rc_mk, _, err_mk)) => {
            if rc_mk != 0 {
                result
                    .failed_viewkeys
                    .extend(entries.iter().map(|entry| entry.viewkey.clone()));
                let lines: Vec<String> = err_mk.lines().map(str::to_owned).collect();
                let (err_msg, fatal_msg) =
                    summarize_rclone_error(&lines, rc_mk, remote_type.as_deref(), "mkdir");
                result.error = if err_msg.is_empty() {
                    format!("rclone mkdir 失败 (code={rc_mk})")
                } else {
                    err_msg
                };
                result.fatal_limit_error = fatal_msg;
                return result;
            }
        }
        Err(_) => {
            result.failed_viewkeys = entries.iter().map(|entry| entry.viewkey.clone()).collect();
            result.error = "rclone 执行已取消".to_owned();
            return result;
        }
    }
    let copy_opts = build_rclone_copy_opts(
        settings,
        remote_type.as_deref(),
        options.on_progress.is_some(),
        false,
    );
    let inline_trust_eligible =
        can_trust_rclone_inline_verify(remote_type.as_deref(), settings, &copy_opts);
    let prehash_algo = match remote_type
        .as_deref()
        .unwrap_or("")
        .trim()
        .to_lowercase()
        .as_str()
    {
        "drive" => Some("md5".to_owned()),
        "onedrive" => Some("sha1".to_owned()),
        _ => None,
    };
    let hash_concurrency = if std::thread::available_parallelism()
        .map(|count| count.get())
        .unwrap_or(2)
        >= 4
    {
        2
    } else {
        1
    };
    let hash_sem = cache.get_or_init_hash_sem(hash_concurrency);
    let prehash = Arc::new(PrehashManager::new(
        prehash_algo.clone(),
        hash_sem,
        cancel_event.clone(),
    ));
    let verify_sem = Arc::new(Semaphore::new(entries.len().clamp(1, 4)));
    let transfer_sem = Arc::new(Semaphore::new((settings.rclone_transfers.max(1)) as usize));
    let same_name: Vec<UploadEntry> = entries
        .iter()
        .filter(|entry| entry.relative == entry.remote_rel)
        .cloned()
        .collect();
    let renamed: Vec<UploadEntry> = entries
        .iter()
        .filter(|entry| entry.relative != entry.remote_rel)
        .cloned()
        .collect();
    let mut verification_entries: Vec<UploadEntry> = Vec::new();
    let mut confirmed_transfers: HashSet<String> = HashSet::new();
    let mut inline_verified: HashSet<String> = HashSet::new();
    let mut verify_error = String::new();
    if !same_name.is_empty() {
        let list_path = {
            let lines: Vec<String> = same_name
                .iter()
                .map(|entry| entry.relative.clone())
                .collect();
            let dir = root.clone();
            tokio::task::spawn_blocking(move || create_upload_file_list(&lines, &dir))
                .await
                .ok()
                .and_then(|result| result.ok())
        };
        let Some(list_path) = list_path else {
            result.failed_viewkeys = same_name
                .iter()
                .map(|entry| entry.viewkey.clone())
                .collect();
            result.error = "无法创建上传文件列表".to_owned();
            prehash.stop_all().await;
            return result;
        };
        let mut cmd = vec![
            rclone.clone(),
            "copy".to_owned(),
            root.to_string_lossy().into_owned(),
            remote_dir.clone(),
        ];
        cmd.extend(copy_opts.iter().cloned());
        cmd.push("--files-from-raw".to_owned());
        cmd.push(list_path.to_string_lossy().into_owned());
        let outcome = run_copy(
            cmd,
            same_name.clone(),
            &rclone,
            &remote_dir,
            remote_type.as_deref(),
            settings,
            cancel_event.clone(),
            budget.as_ref(),
            &remote_options,
            options.on_progress.clone(),
            &prehash,
            prehash_algo.as_deref(),
            inline_trust_eligible,
        )
        .await;
        let _ = tokio::fs::remove_file(&list_path).await;
        if outcome.rc != 0 {
            result.error = outcome.error.clone();
            result.fatal_limit_error = outcome.fatal.clone();
        }
        let cancelled = cancel_event
            .as_ref()
            .is_some_and(|flag| flag.is_cancelled());
        let partial_batch =
            outcome.rc != 0 && outcome.rc != 130 && same_name.len() > 1 && !cancelled;
        if outcome.rc == 0 || partial_batch {
            verification_entries.extend(same_name.iter().cloned());
            confirmed_transfers.extend(outcome.transferred.iter().cloned());
            if outcome.rc == 0 && inline_trust_eligible {
                inline_verified.extend(outcome.transferred.iter().cloned());
            }
        } else {
            result
                .failed_viewkeys
                .extend(same_name.iter().map(|entry| entry.viewkey.clone()));
            let keys: Vec<String> = same_name
                .iter()
                .map(|entry| entry.viewkey.clone())
                .collect();
            prehash.stop(Some(&keys)).await;
        }
        let verify_items = verification_entries.clone();
        let mut outcomes: Vec<(bool, String, String, String)> = Vec::new();
        if verify_items.len() == 1 {
            let entry = &verify_items[0];
            let vk = entry.viewkey.clone();
            outcomes.push(
                verify_and_notify(
                    entry,
                    &rclone,
                    &remote_dir,
                    &root,
                    settings,
                    &transfer_sem,
                    &verify_sem,
                    cancel_event.as_ref(),
                    &prehash,
                    &copy_opts,
                    settings.rclone_timeout_seconds as f64,
                    budget.as_ref(),
                    remote_type.as_deref(),
                    &remote_options,
                    options.on_progress.as_ref(),
                    options.on_file_verified.as_ref(),
                    confirmed_transfers.contains(&vk),
                    inline_verified.contains(&vk),
                    partial_batch,
                )
                .await,
            );
        } else if !verify_items.is_empty() {
            let mut tasks = tokio::task::JoinSet::new();
            for (index, entry) in verify_items.iter().cloned().enumerate() {
                let rclone = rclone.clone();
                let remote_dir = remote_dir.clone();
                let root = root.clone();
                let settings = settings.clone();
                let transfer_sem = transfer_sem.clone();
                let verify_sem = verify_sem.clone();
                let cancel_event = cancel_event.clone();
                let prehash = prehash.clone();
                let copy_opts = copy_opts.clone();
                let budget = budget.clone();
                let remote_type = remote_type.clone();
                let remote_options = remote_options.clone();
                let on_progress = options.on_progress.clone();
                let on_file_verified = options.on_file_verified.clone();
                let confirmed = confirmed_transfers.contains(&entry.viewkey);
                let inline = inline_verified.contains(&entry.viewkey);
                let partial = partial_batch;
                tasks.spawn(async move {
                    let result = verify_and_notify(
                        &entry,
                        &rclone,
                        &remote_dir,
                        &root,
                        &settings,
                        &transfer_sem,
                        &verify_sem,
                        cancel_event.as_ref(),
                        &prehash,
                        &copy_opts,
                        settings.rclone_timeout_seconds as f64,
                        budget.as_ref(),
                        remote_type.as_deref(),
                        &remote_options,
                        on_progress.as_ref(),
                        on_file_verified.as_ref(),
                        confirmed,
                        inline,
                        partial,
                    )
                    .await;
                    (index, result)
                });
            }
            let mut collected: Vec<Option<(bool, String, String, String)>> =
                vec![None; verify_items.len()];
            while let Some(joined) = tasks.join_next().await {
                if let Ok((index, outcome)) = joined
                    && let Some(slot) = collected.get_mut(index)
                {
                    *slot = Some(outcome);
                }
            }
            for outcome in collected.into_iter().flatten() {
                outcomes.push(outcome);
            }
        }
        for (entry, (ok, remote_path, reason, fatal_err)) in
            verify_items.iter().zip(outcomes.iter())
        {
            if !fatal_err.is_empty() && result.fatal_limit_error.is_empty() {
                result.fatal_limit_error = fatal_err.clone();
            }
            if *ok {
                result.uploaded_viewkeys.push(entry.viewkey.clone());
                result
                    .verified_sources
                    .insert(entry.viewkey.clone(), entry.snapshot);
                result
                    .remote_paths
                    .insert(entry.viewkey.clone(), remote_path.clone());
            } else {
                result.failed_viewkeys.push(entry.viewkey.clone());
                if verify_error.is_empty() && !reason.is_empty() {
                    verify_error = reason.clone();
                }
            }
        }
    }
    if !renamed.is_empty()
        && (!result.fatal_limit_error.is_empty()
            || cancel_event
                .as_ref()
                .is_some_and(|flag| flag.is_cancelled()))
    {
        result
            .failed_viewkeys
            .extend(renamed.iter().map(|entry| entry.viewkey.clone()));
        let keys: Vec<String> = renamed.iter().map(|entry| entry.viewkey.clone()).collect();
        prehash.stop(Some(&keys)).await;
    } else if !renamed.is_empty() {
        let renamed_items = renamed.clone();
        let mut tasks = tokio::task::JoinSet::new();
        for (index, entry) in renamed_items.iter().cloned().enumerate() {
            let rclone = rclone.clone();
            let remote_dir = remote_dir.clone();
            let root = root.clone();
            let settings = settings.clone();
            let transfer_sem = transfer_sem.clone();
            let verify_sem = verify_sem.clone();
            let cancel_event = cancel_event.clone();
            let prehash = prehash.clone();
            let copy_opts_for_task = copy_opts.clone();
            let budget = budget.clone();
            let remote_type = remote_type.clone();
            let remote_options = remote_options.clone();
            let on_progress = options.on_progress.clone();
            let on_file_verified = options.on_file_verified.clone();
            tasks.spawn(async move {
                if cancel_event
                    .as_ref()
                    .is_some_and(|flag| flag.is_cancelled())
                {
                    return (
                        index,
                        (
                            false,
                            String::new(),
                            "rclone 执行已取消".to_owned(),
                            String::new(),
                        ),
                    );
                }
                let outcome = {
                    let Some(_permit) = upload_permit(&transfer_sem, cancel_event.as_ref()).await
                    else {
                        return (
                            index,
                            (false, String::new(), "上传已取消".to_owned(), String::new()),
                        );
                    };
                    let cmd = copyto_cmd(&rclone, &entry, &remote_dir, &copy_opts_for_task);
                    run_copy(
                        cmd,
                        vec![entry.clone()],
                        &rclone,
                        &remote_dir,
                        remote_type.as_deref(),
                        &settings,
                        cancel_event.clone(),
                        budget.as_ref(),
                        &remote_options,
                        on_progress.clone(),
                        &prehash,
                        None,
                        false,
                    )
                    .await
                };
                if outcome.rc != 0 {
                    prehash
                        .stop(Some(std::slice::from_ref(&entry.viewkey)))
                        .await;
                    return (index, (false, String::new(), outcome.error, outcome.fatal));
                }
                let transferred_ok = outcome.transferred.contains(&entry.viewkey);
                let (ok, remote_path, reason, verify_fatal) = verify_and_notify(
                    &entry,
                    &rclone,
                    &remote_dir,
                    &root,
                    &settings,
                    &transfer_sem,
                    &verify_sem,
                    cancel_event.as_ref(),
                    &prehash,
                    &copy_opts_for_task,
                    settings.rclone_timeout_seconds as f64,
                    budget.as_ref(),
                    remote_type.as_deref(),
                    &remote_options,
                    on_progress.as_ref(),
                    on_file_verified.as_ref(),
                    transferred_ok,
                    inline_trust_eligible && transferred_ok,
                    false,
                )
                .await;
                prehash
                    .stop(Some(std::slice::from_ref(&entry.viewkey)))
                    .await;
                let fatal = if !verify_fatal.is_empty() {
                    verify_fatal
                } else {
                    outcome.fatal
                };
                (index, (ok, remote_path, reason, fatal))
            });
        }
        let mut collected: Vec<Option<(bool, String, String, String)>> =
            vec![None; renamed_items.len()];
        while let Some(joined) = tasks.join_next().await {
            if let Ok((index, outcome)) = joined
                && let Some(slot) = collected.get_mut(index)
            {
                *slot = Some(outcome);
            }
        }
        for (entry, slot) in renamed_items.iter().zip(collected) {
            let Some((ok, remote_path, reason, fatal_err)) = slot else {
                result.failed_viewkeys.push(entry.viewkey.clone());
                continue;
            };
            if !fatal_err.is_empty() && result.fatal_limit_error.is_empty() {
                result.fatal_limit_error = fatal_err;
            }
            if ok {
                result.uploaded_viewkeys.push(entry.viewkey.clone());
                result
                    .verified_sources
                    .insert(entry.viewkey.clone(), entry.snapshot);
                result
                    .remote_paths
                    .insert(entry.viewkey.clone(), remote_path);
            } else {
                result.failed_viewkeys.push(entry.viewkey.clone());
                if !reason.is_empty() && result.error.is_empty() {
                    result.error = reason.clone();
                }
                if verify_error.is_empty() && !reason.is_empty() {
                    verify_error = reason;
                }
            }
        }
    }
    if !result.failed_viewkeys.is_empty() && result.error.is_empty() {
        result.error = if !verify_error.is_empty() {
            verify_error
        } else {
            "无法确认远端文件与本地内容一致，已保留本地文件".to_owned()
        };
    }
    prehash.stop_all().await;
    result
}

#[cfg(test)]
mod tests {
    use super::*;

    const GIB: u64 = 1024 * MIB;

    #[test]
    fn summarizes_drive_quota_and_classifies_limit_kind() {
        let lines = vec![
            "Failed to copyto: googleapi: Error 403: User rate limit exceeded., userRateLimitExceeded"
                .to_owned(),
            "Fatal error received - not attempting retries".to_owned(),
        ];
        let (message, fatal) = summarize_rclone_error(&lines, 7, Some("drive"), "copyto");
        assert!(message.contains("750GB"));
        assert_eq!(fatal, message);
        assert_eq!(classify_rclone_limit_kind(&fatal), "upload_limit");
        let (storage, fatal_storage) = summarize_rclone_error(
            &["googleapi: Error 403: The user's Drive storage quota has been exceeded., storageQuotaExceeded".to_owned()],
            7,
            Some("drive"),
            "copyto",
        );
        assert!(storage.contains("存储空间已满"));
        assert_eq!(classify_rclone_limit_kind(&fatal_storage), "storage_full");
    }

    #[test]
    fn builds_remote_dir_and_opts_flags() {
        let settings = RuntimeSettings {
            rclone_remote: "gd:".to_owned(),
            rclone_remote_base_dir: "Pornhub".to_owned(),
            rclone_extra_flags: "--buffer-size=16Mi --use-mmap=false".to_owned(),
            ..RuntimeSettings::default()
        };
        assert_eq!(
            build_remote_dir(&settings, "alice", "pornhub").unwrap(),
            "gd:Pornhub/alice"
        );
        let opts = build_rclone_copy_opts(&settings, Some("drive"), false, false);
        assert!(opts.contains(&"--buffer-size=16Mi".to_owned()));
        assert!(opts.contains(&"--use-mmap=false".to_owned()));
        assert!(!opts.contains(&"--ignore-checksum".to_owned()));
        assert!(opts.contains(&"--drive-stop-on-upload-limit".to_owned()));
    }

    #[test]
    fn memory_and_budget_helpers_match_expected_tiers() {
        assert_eq!(
            resolve_upload_buffer_budget(Some("16"), Some(4 * GIB)),
            64 * MIB
        );
        assert_eq!(
            resolve_upload_buffer_budget(Some("1Gi"), Some(GIB)),
            1024 * MIB
        );
        assert_eq!(parse_upload_buffer_budget_override(Some("auto")), None);
    }
}
