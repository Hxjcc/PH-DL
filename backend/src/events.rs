//! In-memory event bus for WebSocket progress, logs, and status snapshots.
//!
//! Semantic port of `backend/app/engine/events.py`.

use std::collections::hash_map::DefaultHasher;
use std::collections::{HashMap, HashSet, VecDeque};
use std::hash::{Hash, Hasher};
use std::sync::{Arc, LazyLock, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use chrono::{SecondsFormat, Utc};
use rand::RngCore;
use serde_json::{Map, Value, json};
use tokio::sync::Notify;
use tokio::task::AbortHandle;

use crate::db::repo::detect_site_from_url;
use crate::db::schema::JOB_SUMMARY_URL_LIMIT;
use crate::redaction::redact_diagnostic;

pub const SUBSCRIBER_QUEUE_MAXSIZE: usize = 500;
const NET_TX_WINDOW_SECONDS: f64 = 2.0;
const NET_TX_MIN_SPAN_SECONDS: f64 = 0.5;
const NET_TX_SAMPLE_INTERVAL_SECONDS: f64 = 0.2;
const NET_TX_ACK_RATIO: f64 = 0.02;
const UPLOAD_RESCALE_INTERVAL_SECONDS: f64 = 0.25;
const JOB_URL_SITE_CACHE_LIMIT: usize = 200;
const TELEMETRY_EVENTS: [&str; 4] = ["item_progress", "job_scheduler", "job_scan", "log"];

/// Sum non-loopback `(rx_bytes, tx_bytes)` from Linux `/proc/net/dev`.
pub fn read_linux_net_bytes(proc_net_dev_path: &str) -> Option<(u64, u64)> {
    let content = std::fs::read_to_string(proc_net_dev_path).ok()?;
    let mut rx_total: u64 = 0;
    let mut tx_total: u64 = 0;
    let mut found = false;
    for line in content.lines().skip(2) {
        let Some((iface, rest)) = line.split_once(':') else {
            continue;
        };
        let iface = iface.trim();
        if iface.is_empty() || iface == "lo" {
            continue;
        }
        let fields: Vec<&str> = rest.split_whitespace().collect();
        if fields.len() < 9 {
            continue;
        }
        let Ok(rx) = fields[0].parse::<u64>() else {
            continue;
        };
        let Ok(tx) = fields[8].parse::<u64>() else {
            continue;
        };
        rx_total = rx_total.saturating_add(rx);
        tx_total = tx_total.saturating_add(tx);
        found = true;
    }
    if found {
        Some((rx_total, tx_total))
    } else {
        None
    }
}

static MONOTONIC_START: LazyLock<Instant> = LazyLock::new(Instant::now);

fn monotonic_seconds() -> f64 {
    MONOTONIC_START.elapsed().as_secs_f64()
}

/// Estimate actual container outbound upload bandwidth from Linux NIC counters.
pub struct NetTxRateMeter {
    reader: Box<dyn Fn() -> Option<(u64, u64)> + Send + Sync>,
    clock: Box<dyn Fn() -> f64 + Send + Sync>,
    window_seconds: f64,
    min_span_seconds: f64,
    sample_interval: f64,
    samples: VecDeque<(f64, u64, u64)>,
    disabled: bool,
}

impl Default for NetTxRateMeter {
    fn default() -> Self {
        Self::new()
    }
}

impl NetTxRateMeter {
    pub fn new() -> Self {
        Self::with_reader_clock(
            Box::new(|| read_linux_net_bytes("/proc/net/dev")),
            Box::new(monotonic_seconds),
            NET_TX_WINDOW_SECONDS,
            NET_TX_MIN_SPAN_SECONDS,
            NET_TX_SAMPLE_INTERVAL_SECONDS,
        )
    }

    pub fn with_reader_clock(
        reader: Box<dyn Fn() -> Option<(u64, u64)> + Send + Sync>,
        clock: Box<dyn Fn() -> f64 + Send + Sync>,
        window_seconds: f64,
        min_span_seconds: f64,
        sample_interval: f64,
    ) -> Self {
        Self {
            reader,
            clock,
            window_seconds,
            min_span_seconds,
            sample_interval,
            samples: VecDeque::new(),
            disabled: false,
        }
    }

    pub fn sample(&mut self) {
        if self.disabled {
            return;
        }
        let now = (self.clock)();
        if let Some(last) = self.samples.back()
            && (now - last.0) < self.sample_interval
        {
            return;
        }
        let reading = (self.reader)();
        let Some((rx_bytes, tx_bytes)) = reading else {
            if self.samples.is_empty() {
                self.disabled = true;
            }
            return;
        };
        if let Some(last) = self.samples.back()
            && (rx_bytes < last.1 || tx_bytes < last.2)
        {
            self.samples.clear();
        }
        self.samples.push_back((now, rx_bytes, tx_bytes));
        let cutoff = now - self.window_seconds;
        while self.samples.len() > 2 && self.samples[1].0 <= cutoff {
            self.samples.pop_front();
        }
    }

    pub fn upload_ceiling_bps(&mut self) -> Option<f64> {
        self.sample();
        if self.samples.len() < 2 {
            return None;
        }
        let old = self.samples.front()?;
        let new = self.samples.back()?;
        let span = new.0 - old.0;
        if span < self.min_span_seconds {
            return None;
        }
        let nic_tx_bps = (new.2.saturating_sub(old.2) as f64 / span).max(0.0);
        let nic_rx_bps = (new.1.saturating_sub(old.1) as f64 / span).max(0.0);
        Some((nic_tx_bps - nic_rx_bps * NET_TX_ACK_RATIO).max(0.0))
    }
}

fn is_hls_url(url: Option<&Value>) -> bool {
    let Some(Value::String(raw)) = url else {
        return false;
    };
    let raw = raw.trim();
    if raw.is_empty() || !raw.to_lowercase().contains(".m3u8") {
        return false;
    }
    let without_scheme = match raw.find("://") {
        Some(index) => {
            let after = &raw[index + 3..];
            match after.find(['/', '?', '#']) {
                Some(path_start) => &after[path_start..],
                None => "",
            }
        }
        None => raw,
    };
    let path = without_scheme
        .split(['?', '#'])
        .next()
        .unwrap_or("")
        .to_lowercase();
    path.ends_with(".m3u8") || path.contains(".m3u8")
}

/// Return a copy of a job item with `download_url` masked and `is_hls` added.
pub fn public_job_item(item: &Map<String, Value>) -> Map<String, Value> {
    let temp_path = item.get("temp_path").and_then(Value::as_str).unwrap_or("");
    let video_format = item.get("video_format").and_then(Value::as_str);
    let is_hls = match video_format {
        Some(fmt) if !fmt.is_empty() => fmt == "hls",
        _ => temp_path.to_lowercase().ends_with(".hls") || is_hls_url(item.get("download_url")),
    };
    let mut result = item.clone();
    result.insert("download_url".to_owned(), Value::String(String::new()));
    result.insert("is_hls".to_owned(), Value::Bool(is_hls));
    result
}

fn is_droppable_telemetry(packet: &Value) -> bool {
    let Some(object) = packet.as_object() else {
        return false;
    };
    let Some(event_type) = object.get("type").and_then(Value::as_str) else {
        return false;
    };
    if !TELEMETRY_EVENTS.contains(&event_type) {
        return false;
    }
    let cleared = object
        .get("data")
        .and_then(Value::as_object)
        .and_then(|data| data.get("cleared"))
        == Some(&Value::Bool(true));
    !cleared
}

struct SubscriberState {
    queue: VecDeque<Value>,
    needs_resync: bool,
    resync_enqueued: bool,
    log_watermark: Option<Value>,
}

struct SubscriberInner {
    state: Mutex<SubscriberState>,
    notify: Notify,
}

/// Per-subscriber bounded queue with telemetry shedding and resync coalescing.
#[derive(Clone)]
pub struct SubscriberQueue {
    inner: Arc<SubscriberInner>,
}

impl SubscriberQueue {
    fn new() -> Self {
        Self {
            inner: Arc::new(SubscriberInner {
                state: Mutex::new(SubscriberState {
                    queue: VecDeque::with_capacity(SUBSCRIBER_QUEUE_MAXSIZE),
                    needs_resync: false,
                    resync_enqueued: false,
                    log_watermark: None,
                }),
                notify: Notify::new(),
            }),
        }
    }

    fn lock(&self) -> MutexGuard<'_, SubscriberState> {
        self.inner
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    pub fn publish(&self, packet: Value) {
        let notify = {
            let mut state = self.lock();
            if state.queue.len() >= SUBSCRIBER_QUEUE_MAXSIZE {
                if is_droppable_telemetry(&packet) {
                    return;
                }
                if let Some(index) = state.queue.iter().position(is_droppable_telemetry) {
                    state.queue.remove(index);
                } else {
                    if let Some(front) = state.queue.pop_front()
                        && front.get("type").and_then(Value::as_str) == Some("resync_required")
                    {
                        state.resync_enqueued = false;
                    }
                    state.needs_resync = true;
                }
            }
            state.queue.push_back(packet);
            true
        };
        if notify {
            self.inner.notify.notify_waiters();
        }
    }

    pub fn enqueue_resync_if_needed(&self) {
        let notify = {
            let mut state = self.lock();
            if state.needs_resync
                && !state.resync_enqueued
                && state.queue.len() < SUBSCRIBER_QUEUE_MAXSIZE
            {
                state
                    .queue
                    .push_back(json!({"type": "resync_required", "data": {}}));
                state.resync_enqueued = true;
                state.needs_resync = false;
                true
            } else {
                false
            }
        };
        if notify {
            self.inner.notify.notify_waiters();
        }
    }

    pub fn mark_resync_dequeued(&self) {
        let mut state = self.lock();
        state.resync_enqueued = false;
    }

    pub fn len(&self) -> usize {
        self.lock().queue.len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn is_full(&self) -> bool {
        self.len() >= SUBSCRIBER_QUEUE_MAXSIZE
    }

    /// Pop one packet and run the consumer-side resync maintenance.
    pub fn try_pop(&self) -> Option<Value> {
        let mut state = self.lock();
        let mut event = state.queue.pop_front()?;
        if event.get("type").and_then(Value::as_str) == Some("resync_required") {
            state.resync_enqueued = false;
            // A clear can be evicted after resync has already been enqueued.
            if let Some(mark) = &state.log_watermark {
                event["data"] = mark.clone();
            }
        }
        if state.needs_resync
            && !state.resync_enqueued
            && state.queue.len() < SUBSCRIBER_QUEUE_MAXSIZE
        {
            state
                .queue
                .push_back(json!({"type": "resync_required", "data": {}}));
            state.resync_enqueued = true;
            state.needs_resync = false;
        }
        Some(event)
    }

    /// Wait until the next packet is available, then pop it.
    pub async fn pop(&self) -> Value {
        loop {
            let notified = self.inner.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if let Some(event) = self.try_pop() {
                return event;
            }
            notified.await;
        }
    }
}

fn utc_iso_secs() -> String {
    Utc::now().to_rfc3339_opts(SecondsFormat::Secs, false)
}

fn utc_iso_millis() -> String {
    Utc::now().to_rfc3339_opts(SecondsFormat::Millis, false)
}

fn round_to(value: f64, decimals: i32) -> f64 {
    let factor = 10_f64.powi(decimals);
    (value * factor).round() / factor
}

fn json_truthy(value: Option<&Value>) -> bool {
    match value {
        None | Some(Value::Null) => false,
        Some(Value::Bool(value)) => *value,
        Some(Value::Number(number)) => number.as_f64().map(|v| v != 0.0).unwrap_or(false),
        Some(Value::String(text)) => !text.is_empty(),
        Some(Value::Array(items)) => !items.is_empty(),
        Some(Value::Object(map)) => !map.is_empty(),
    }
}

fn value_i64(value: Option<&Value>) -> Option<i64> {
    match value? {
        Value::Number(number) => number
            .as_i64()
            .or_else(|| number.as_u64().map(|v| v as i64)),
        Value::String(text) => text.trim().parse::<i64>().ok(),
        Value::Bool(value) => Some(i64::from(*value)),
        _ => None,
    }
}

fn value_f64(value: Option<&Value>) -> f64 {
    match value {
        Some(Value::Number(number)) => number.as_f64().unwrap_or(0.0),
        Some(Value::String(text)) => text.trim().parse::<f64>().unwrap_or(0.0),
        _ => 0.0,
    }
}

fn needs_upload_rescale_broadcast(target: f64, last_sent: f64, scale: f64) -> bool {
    (target - last_sent).abs() >= (131072.0_f64).max(last_sent * 0.1)
        || (scale == 1.0 && (target - last_sent).abs() > 0.5)
}

fn hash_params(raw: &str) -> u64 {
    let mut hasher = DefaultHasher::new();
    raw.hash(&mut hasher);
    hasher.finish()
}

struct EventBusState {
    subscribers: HashMap<u64, SubscriberQueue>,
    next_subscriber_id: u64,
    logs: VecDeque<Value>,
    max_logs: usize,
    boot_id: String,
    log_seq: u64,
    cleared_through: Option<u64>,
    live_progress: HashMap<i64, Map<String, Value>>,
    raw_upload_speeds: HashMap<i64, f64>,
    job_upload_items: HashMap<i64, HashSet<i64>>,
    item_upload_job: HashMap<i64, i64>,
    last_broadcast_upload_speed: HashMap<i64, f64>,
    pending_upload_rescale_scale: HashMap<i64, f64>,
    upload_rescale_timers: HashMap<i64, AbortHandle>,
    scheduler_status: HashMap<i64, Map<String, Value>>,
    scan_status: HashMap<i64, Map<String, Value>>,
    cancelling_jobs: HashSet<i64>,
    job_url_sites: VecDeque<((i64, u64), Vec<String>)>,
}

impl EventBusState {
    fn job_summary_in(&mut self, job: &Map<String, Value>) -> Map<String, Value> {
        let mut summary = job.clone();
        summary.remove("params_json");
        let has_export = job.contains_key("export_text");
        summary.remove("export_text");
        if has_export {
            summary.insert(
                "has_export_text".to_owned(),
                Value::Bool(json_truthy(job.get("export_text"))),
            );
        }
        let Some(params) = job.get("params").and_then(Value::as_object) else {
            return summary;
        };
        let Some(Value::Array(urls)) = params.get("urls") else {
            return summary;
        };
        let key = match (
            job.get("id").and_then(Value::as_i64),
            job.get("params_json").and_then(Value::as_str),
        ) {
            (Some(id), Some(raw)) => Some((id, hash_params(raw))),
            _ => None,
        };
        let cached = key.and_then(|key| {
            let index = self.job_url_sites.iter().position(|(k, _)| *k == key)?;
            let (_, sites) = self.job_url_sites.remove(index)?;
            self.job_url_sites.push_back((key, sites.clone()));
            Some(sites)
        });
        let sites = match cached {
            Some(sites) => sites,
            None => {
                let mut found: Vec<String> = Vec::new();
                for url in urls {
                    if let Value::String(text) = url
                        && !text.is_empty()
                    {
                        let site = detect_site_from_url(text);
                        if !found.contains(&site) {
                            found.push(site);
                        }
                        if found.len() == 2 {
                            break;
                        }
                    }
                }
                found.sort();
                if let Some(key) = key {
                    self.job_url_sites.push_back((key, found.clone()));
                    while self.job_url_sites.len() > JOB_URL_SITE_CACHE_LIMIT {
                        self.job_url_sites.pop_front();
                    }
                }
                found
            }
        };
        let mut summary_params = params.clone();
        summary_params.insert("url_count".to_owned(), Value::from(urls.len() as i64));
        summary_params.insert(
            "url_sites".to_owned(),
            Value::Array(sites.into_iter().map(Value::String).collect()),
        );
        if urls.len() > JOB_SUMMARY_URL_LIMIT {
            summary_params.remove("urls");
        }
        summary.insert("params".to_owned(), Value::Object(summary_params));
        summary
    }

    fn broadcast_in(&mut self, event_type: &str, data: Value) {
        if self.subscribers.is_empty() {
            return;
        }
        if !self.cancelling_jobs.is_empty()
            && let Some(object) = data.as_object()
        {
            if event_type == "job_updated"
                && value_i64(object.get("id")).is_some_and(|id| self.cancelling_jobs.contains(&id))
            {
                let status = object.get("status").and_then(Value::as_str);
                if matches!(status, Some("queued" | "scanning" | "running")) {
                    return;
                }
            }
            if matches!(
                event_type,
                "item_updated" | "job_items_changed" | "item_progress"
            ) && value_i64(object.get("job_id"))
                .is_some_and(|job_id| self.cancelling_jobs.contains(&job_id))
            {
                return;
            }
        }
        let data = match event_type {
            "item_updated" => match data.as_object() {
                Some(object) => Value::Object(public_job_item(object)),
                None => data,
            },
            "job_updated" => match data.as_object() {
                Some(object) => Value::Object(self.job_summary_in(object)),
                None => data,
            },
            _ => data,
        };
        let packet = json!({
            "type": event_type,
            "ts": utc_iso_millis(),
            "data": data,
        });
        for subscriber in self.subscribers.values() {
            subscriber.publish(packet.clone());
        }
    }

    fn cancel_upload_rescale_in(&mut self, job_id: i64) {
        if let Some(handle) = self.upload_rescale_timers.remove(&job_id) {
            handle.abort();
        }
        self.pending_upload_rescale_scale.remove(&job_id);
    }

    fn untrack_upload_item_in(&mut self, item_id: i64) {
        self.raw_upload_speeds.remove(&item_id);
        self.last_broadcast_upload_speed.remove(&item_id);
        if let Some(job_id) = self.item_upload_job.remove(&item_id)
            && let Some(items) = self.job_upload_items.get_mut(&job_id)
        {
            items.remove(&item_id);
            if items.is_empty() {
                self.job_upload_items.remove(&job_id);
                self.cancel_upload_rescale_in(job_id);
            }
        }
    }

    fn flush_upload_rescale_in(&mut self, job_id: i64) {
        self.upload_rescale_timers.remove(&job_id);
        let scale = self
            .pending_upload_rescale_scale
            .remove(&job_id)
            .unwrap_or(1.0);
        if self.subscribers.is_empty() || self.cancelling_jobs.contains(&job_id) {
            return;
        }
        let Some(job_uploading) = self.job_upload_items.get(&job_id).cloned() else {
            return;
        };
        let mut ids: Vec<i64> = job_uploading.into_iter().collect();
        ids.sort_unstable();
        for item_id in ids {
            let Some(entry) = self.live_progress.get(&item_id).cloned() else {
                continue;
            };
            if value_i64(entry.get("job_id")) != Some(job_id)
                || entry.get("phase").and_then(Value::as_str) != Some("uploading")
            {
                continue;
            }
            let target = value_f64(entry.get("speed_bps"));
            let last_sent = self.last_broadcast_upload_speed.get(&item_id).copied();
            if last_sent.is_none()
                || needs_upload_rescale_broadcast(target, last_sent.unwrap_or(0.0), scale)
            {
                self.last_broadcast_upload_speed.insert(item_id, target);
                self.broadcast_in("item_progress", Value::Object(entry));
            }
        }
    }

    fn clear_scheduler_status_in(&mut self, job_id: i64) {
        if self.scheduler_status.remove(&job_id).is_some() {
            self.broadcast_in("job_scheduler", json!({"job_id": job_id, "cleared": true}));
        }
    }

    fn clear_scan_status_in(&mut self, job_id: i64) {
        if self.scan_status.remove(&job_id).is_some() {
            self.broadcast_in("job_scan", json!({"job_id": job_id, "cleared": true}));
        }
    }
}

struct EventBusInner {
    state: Mutex<EventBusState>,
    redact: Box<dyn Fn(&str) -> String + Send + Sync>,
    net_meter: Mutex<NetTxRateMeter>,
    net_ceiling_active: Box<dyn Fn() -> bool + Send + Sync>,
    upload_rescale_interval: f64,
}

/// Thread-safe in-memory event bus shared by HTTP, WebSocket, and engine code.
#[derive(Clone)]
pub struct EventBus {
    inner: Arc<EventBusInner>,
}

impl Default for EventBus {
    fn default() -> Self {
        Self::new(500, |text| redact_diagnostic(text, &[]))
    }
}

impl EventBus {
    pub fn new(max_logs: usize, redact: impl Fn(&str) -> String + Send + Sync + 'static) -> Self {
        Self::with_options(
            max_logs,
            redact,
            None,
            None,
            UPLOAD_RESCALE_INTERVAL_SECONDS,
        )
    }

    pub fn with_options(
        max_logs: usize,
        redact: impl Fn(&str) -> String + Send + Sync + 'static,
        net_tx_meter: Option<NetTxRateMeter>,
        net_ceiling_active: Option<Box<dyn Fn() -> bool + Send + Sync>>,
        upload_rescale_interval: f64,
    ) -> Self {
        let mut boot_bytes = [0_u8; 4];
        rand::thread_rng().fill_bytes(&mut boot_bytes);
        Self {
            inner: Arc::new(EventBusInner {
                state: Mutex::new(EventBusState {
                    subscribers: HashMap::new(),
                    next_subscriber_id: 0,
                    logs: VecDeque::new(),
                    max_logs,
                    boot_id: hex::encode(boot_bytes),
                    log_seq: 0,
                    cleared_through: None,
                    live_progress: HashMap::new(),
                    raw_upload_speeds: HashMap::new(),
                    job_upload_items: HashMap::new(),
                    item_upload_job: HashMap::new(),
                    last_broadcast_upload_speed: HashMap::new(),
                    pending_upload_rescale_scale: HashMap::new(),
                    upload_rescale_timers: HashMap::new(),
                    scheduler_status: HashMap::new(),
                    scan_status: HashMap::new(),
                    cancelling_jobs: HashSet::new(),
                    job_url_sites: VecDeque::new(),
                }),
                redact: Box::new(redact),
                net_meter: Mutex::new(net_tx_meter.unwrap_or_default()),
                net_ceiling_active: net_ceiling_active.unwrap_or_else(|| {
                    Box::new(crate::services::subprocesses::has_active_real_upload_processes)
                }),
                upload_rescale_interval: upload_rescale_interval.max(0.0),
            }),
        }
    }

    fn lock_state(&self) -> MutexGuard<'_, EventBusState> {
        self.inner
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// Produce the compact job summary shared by jobs list, overview, detail, and WS events.
    pub fn job_summary(&self, job: &Map<String, Value>) -> Map<String, Value> {
        let mut state = self.lock_state();
        state.job_summary_in(job)
    }

    pub fn subscribe(&self) -> SubscriberQueue {
        let mut state = self.lock_state();
        let was_empty = state.subscribers.is_empty();
        state.next_subscriber_id += 1;
        let id = state.next_subscriber_id;
        let queue = SubscriberQueue::new();
        if let Some(through_id) = state.cleared_through {
            queue.lock().log_watermark = Some(json!({
                "boot_id": state.boot_id,
                "through_id": through_id,
            }));
        }
        state.subscribers.insert(id, queue.clone());
        if was_empty && !state.raw_upload_speeds.is_empty() {
            let item_ids: Vec<i64> = state.raw_upload_speeds.keys().copied().collect();
            for item_id in item_ids {
                if let Some(entry) = state.live_progress.get(&item_id)
                    && entry.get("phase").and_then(Value::as_str) == Some("uploading")
                {
                    let speed = value_f64(entry.get("speed_bps"));
                    state.last_broadcast_upload_speed.insert(item_id, speed);
                }
            }
        }
        queue
    }

    pub fn unsubscribe(&self, queue: &SubscriberQueue) {
        let mut state = self.lock_state();
        let mut matching_id = None;
        for (id, subscriber) in &state.subscribers {
            if Arc::ptr_eq(&subscriber.inner, &queue.inner) {
                matching_id = Some(*id);
                break;
            }
        }
        if let Some(id) = matching_id {
            state.subscribers.remove(&id);
        }
        if state.subscribers.is_empty() {
            let job_ids: Vec<i64> = state.upload_rescale_timers.keys().copied().collect();
            for job_id in job_ids {
                state.cancel_upload_rescale_in(job_id);
            }
            state.pending_upload_rescale_scale.clear();
        }
    }

    pub fn subscriber_count(&self) -> usize {
        self.lock_state().subscribers.len()
    }

    pub fn broadcast(&self, event_type: &str, data: Value) {
        let mut state = self.lock_state();
        state.broadcast_in(event_type, data);
    }

    pub fn emit_log(&self, level: &str, message: &str, job_id: Option<i64>) {
        let level_raw = if level.is_empty() { "INFO" } else { level };
        let lvl = level_raw.to_uppercase();
        let message = (self.inner.redact)(message);
        {
            let mut state = self.lock_state();
            state.log_seq += 1;
            let mut entry = Map::new();
            entry.insert("id".to_owned(), Value::from(state.log_seq));
            entry.insert("boot_id".to_owned(), Value::String(state.boot_id.clone()));
            entry.insert("ts".to_owned(), Value::String(utc_iso_secs()));
            entry.insert("level".to_owned(), Value::String(lvl.clone()));
            entry.insert(
                "job_id".to_owned(),
                job_id.map(Value::from).unwrap_or(Value::Null),
            );
            entry.insert("message".to_owned(), Value::String(message.clone()));
            state.logs.push_back(Value::Object(entry.clone()));
            while state.logs.len() > state.max_logs {
                state.logs.pop_front();
            }
            state.broadcast_in("log", Value::Object(entry));
        }
        let prefix = job_id.map(|id| format!("[Job #{id}] ")).unwrap_or_default();
        let text = format!("{prefix}{message}");
        match lvl.as_str() {
            "ERROR" | "CRITICAL" => tracing::error!("{text}"),
            "WARNING" | "WARN" => tracing::warn!("{text}"),
            "DEBUG" => tracing::debug!("{text}"),
            _ => tracing::info!("{text}"),
        }
    }

    fn schedule_or_flush_upload_rescale(&self, state: &mut EventBusState, job_id: i64, scale: f64) {
        if state.subscribers.is_empty() || state.cancelling_jobs.contains(&job_id) {
            state.cancel_upload_rescale_in(job_id);
            return;
        }
        state.pending_upload_rescale_scale.insert(job_id, scale);
        if self.inner.upload_rescale_interval <= 0.0 {
            state.flush_upload_rescale_in(job_id);
            return;
        }
        let Ok(handle) = tokio::runtime::Handle::try_current() else {
            state.flush_upload_rescale_in(job_id);
            return;
        };
        if state.upload_rescale_timers.contains_key(&job_id) {
            return;
        }
        let bus = self.clone();
        let interval = Duration::from_secs_f64(self.inner.upload_rescale_interval);
        let join = handle.spawn(async move {
            tokio::time::sleep(interval).await;
            let mut state = bus.lock_state();
            state.flush_upload_rescale_in(job_id);
        });
        state
            .upload_rescale_timers
            .insert(job_id, join.abort_handle());
    }

    pub fn emit_item_progress(
        &self,
        job_id: i64,
        item_id: i64,
        bytes_downloaded: i64,
        bytes_total: i64,
        speed_bps: f64,
        phase: &str,
    ) {
        self.emit_item_progress_with_estimated(
            job_id,
            item_id,
            bytes_downloaded,
            bytes_total,
            speed_bps,
            phase,
            false,
        );
    }

    #[allow(clippy::too_many_arguments)]
    pub fn emit_item_progress_with_estimated(
        &self,
        job_id: i64,
        item_id: i64,
        bytes_downloaded: i64,
        bytes_total: i64,
        speed_bps: f64,
        phase: &str,
        estimated_total: bool,
    ) {
        let mut state = self.lock_state();
        if state.cancelling_jobs.contains(&job_id) {
            return;
        }
        let norm_phase = if phase.trim().is_empty() {
            "downloading".to_owned()
        } else {
            phase.trim().to_lowercase()
        };
        {
            let mut meter = self
                .inner
                .net_meter
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            meter.sample();
        }
        let raw_speed = if speed_bps.is_nan() {
            0.0
        } else {
            speed_bps.max(0.0)
        };

        if norm_phase != "uploading" {
            state.untrack_upload_item_in(item_id);
            let mut payload = Map::new();
            payload.insert("job_id".to_owned(), Value::from(job_id));
            payload.insert("item_id".to_owned(), Value::from(item_id));
            payload.insert("bytes_downloaded".to_owned(), Value::from(bytes_downloaded));
            payload.insert("bytes_total".to_owned(), Value::from(bytes_total));
            payload.insert("speed_bps".to_owned(), json!(round_to(raw_speed, 1)));
            payload.insert("phase".to_owned(), Value::String(norm_phase));
            if estimated_total {
                payload.insert("estimated_total".to_owned(), Value::Bool(true));
            }
            state.live_progress.insert(item_id, payload.clone());
            state.broadcast_in("item_progress", Value::Object(payload));
            return;
        }

        if let Some(prev_job) = state.item_upload_job.get(&item_id).copied()
            && prev_job != job_id
        {
            let mut remove_prev = false;
            if let Some(items) = state.job_upload_items.get_mut(&prev_job) {
                items.remove(&item_id);
                remove_prev = items.is_empty();
            }
            if remove_prev {
                state.job_upload_items.remove(&prev_job);
                state.cancel_upload_rescale_in(prev_job);
            }
        }
        state.item_upload_job.insert(item_id, job_id);
        state
            .job_upload_items
            .entry(job_id)
            .or_default()
            .insert(item_id);
        state.raw_upload_speeds.insert(item_id, raw_speed);

        let mut payload = Map::new();
        payload.insert("job_id".to_owned(), Value::from(job_id));
        payload.insert("item_id".to_owned(), Value::from(item_id));
        payload.insert("bytes_downloaded".to_owned(), Value::from(bytes_downloaded));
        payload.insert("bytes_total".to_owned(), Value::from(bytes_total));
        payload.insert("speed_bps".to_owned(), json!(round_to(raw_speed, 1)));
        payload.insert("phase".to_owned(), Value::String(norm_phase));
        state.live_progress.insert(item_id, payload.clone());

        let ceiling = if (self.inner.net_ceiling_active)() {
            let mut meter = self
                .inner
                .net_meter
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            meter.upload_ceiling_bps()
        } else {
            None
        };

        if let Some(ceiling) = ceiling {
            let mut uploading: Vec<i64> = state
                .job_upload_items
                .get(&job_id)
                .map(|items| items.iter().copied().collect())
                .unwrap_or_default();
            uploading.sort_unstable();
            let raw_total: f64 = uploading
                .iter()
                .map(|item| state.raw_upload_speeds.get(item).copied().unwrap_or(0.0))
                .sum();
            let scale = if raw_total > ceiling && raw_total > 0.0 {
                ceiling / raw_total
            } else {
                1.0
            };
            let scaled_speed = round_to(raw_speed * scale, 1);
            payload.insert("speed_bps".to_owned(), json!(scaled_speed));
            state.live_progress.insert(item_id, payload.clone());
            state.broadcast_in("item_progress", Value::Object(payload));
            state
                .last_broadcast_upload_speed
                .insert(item_id, scaled_speed);

            let mut needs_peer_flush = false;
            for other_id in uploading {
                if other_id == item_id {
                    continue;
                }
                let Some(other_entry) = state.live_progress.get(&other_id).cloned() else {
                    continue;
                };
                if other_entry.get("phase").and_then(Value::as_str) != Some("uploading") {
                    continue;
                }
                let other_raw = state
                    .raw_upload_speeds
                    .get(&other_id)
                    .copied()
                    .unwrap_or(0.0);
                let target = round_to(other_raw * scale, 1);
                let prev = value_f64(other_entry.get("speed_bps"));
                if target != prev {
                    let mut updated = other_entry.clone();
                    updated.insert("speed_bps".to_owned(), json!(target));
                    state.live_progress.insert(other_id, updated);
                }
                let last_sent = state
                    .last_broadcast_upload_speed
                    .get(&other_id)
                    .copied()
                    .unwrap_or(prev);
                if needs_upload_rescale_broadcast(target, last_sent, scale) {
                    needs_peer_flush = true;
                }
            }
            if needs_peer_flush {
                self.schedule_or_flush_upload_rescale(&mut state, job_id, scale);
            } else {
                state.cancel_upload_rescale_in(job_id);
            }
            return;
        }

        let speed = value_f64(payload.get("speed_bps"));
        state.broadcast_in("item_progress", Value::Object(payload));
        state.last_broadcast_upload_speed.insert(item_id, speed);
    }

    pub fn stop_item_upload_speed(&self, item_id: i64) {
        let mut state = self.lock_state();
        state.untrack_upload_item_in(item_id);
        let Some(entry) = state.live_progress.get(&item_id).cloned() else {
            return;
        };
        let phase = entry.get("phase").and_then(Value::as_str).unwrap_or("");
        let speed = value_f64(entry.get("speed_bps"));
        if phase == "uploading" && speed > 0.0 {
            let mut updated = entry.clone();
            updated.insert("speed_bps".to_owned(), json!(0.0));
            state.live_progress.insert(item_id, updated.clone());
            if let Some(job_id) = value_i64(entry.get("job_id"))
                && !state.cancelling_jobs.contains(&job_id)
            {
                state.broadcast_in("item_progress", Value::Object(updated));
            }
        }
    }

    pub fn clear_item_progress(&self, item_id: i64) {
        let mut state = self.lock_state();
        let entry = state.live_progress.remove(&item_id);
        state.untrack_upload_item_in(item_id);
        if let Some(entry) = entry
            && let Some(job_id) = value_i64(entry.get("job_id"))
            && !state.cancelling_jobs.contains(&job_id)
        {
            state.broadcast_in(
                "item_progress",
                json!({"job_id": job_id, "item_id": item_id, "cleared": true}),
            );
        }
    }

    pub fn emit_scheduler_status(&self, job_id: i64, status: &Map<String, Value>) {
        let mut state = self.lock_state();
        if state.cancelling_jobs.contains(&job_id) {
            return;
        }
        let mut payload = Map::new();
        payload.insert("job_id".to_owned(), Value::from(job_id));
        for (key, value) in status {
            payload.insert(key.clone(), value.clone());
        }
        state.scheduler_status.insert(job_id, payload.clone());
        state.broadcast_in("job_scheduler", Value::Object(payload));
    }

    pub fn clear_scheduler_status(&self, job_id: i64) {
        let mut state = self.lock_state();
        state.clear_scheduler_status_in(job_id);
    }

    pub fn emit_scan_status(&self, job_id: i64, status: &Map<String, Value>) {
        let mut state = self.lock_state();
        if state.cancelling_jobs.contains(&job_id) {
            return;
        }
        let mut payload = Map::new();
        payload.insert("job_id".to_owned(), Value::from(job_id));
        for (key, value) in status {
            payload.insert(key.clone(), value.clone());
        }
        state.scan_status.insert(job_id, payload.clone());
        state.broadcast_in("job_scan", Value::Object(payload));
    }

    pub fn clear_scan_status(&self, job_id: i64) {
        let mut state = self.lock_state();
        state.clear_scan_status_in(job_id);
    }

    pub fn clear_job_progress(&self, job_id: i64) {
        let mut state = self.lock_state();
        let keys: Vec<i64> = state
            .live_progress
            .iter()
            .filter(|(_, entry)| value_i64(entry.get("job_id")) == Some(job_id))
            .map(|(item_id, _)| *item_id)
            .collect();
        for item_id in keys {
            state.live_progress.remove(&item_id);
            state.untrack_upload_item_in(item_id);
        }
        let leftover: Vec<i64> = state
            .job_upload_items
            .remove(&job_id)
            .map(|items| items.into_iter().collect())
            .unwrap_or_default();
        for item_id in leftover {
            state.raw_upload_speeds.remove(&item_id);
            state.last_broadcast_upload_speed.remove(&item_id);
            state.item_upload_job.remove(&item_id);
        }
        state.cancel_upload_rescale_in(job_id);
        state.clear_scheduler_status_in(job_id);
        state.clear_scan_status_in(job_id);
    }

    pub fn set_job_cancelling(&self, job_id: i64) {
        let mut state = self.lock_state();
        state.cancel_upload_rescale_in(job_id);
        if state.cancelling_jobs.insert(job_id) {
            state.broadcast_in(
                "job_cancelling",
                json!({"job_id": job_id, "cancelling": true}),
            );
        }
    }

    pub fn clear_job_cancelling(&self, job_id: i64) {
        let mut state = self.lock_state();
        if state.cancelling_jobs.remove(&job_id) {
            state.broadcast_in(
                "job_cancelling",
                json!({"job_id": job_id, "cancelling": false}),
            );
        }
    }

    pub fn cancelling_jobs_snapshot(&self) -> Vec<i64> {
        let state = self.lock_state();
        let mut jobs: Vec<i64> = state.cancelling_jobs.iter().copied().collect();
        jobs.sort_unstable();
        jobs
    }

    pub fn recent_logs(&self, limit: usize) -> Vec<Value> {
        if limit == 0 {
            return Vec::new();
        }
        let state = self.lock_state();
        let skip = state.logs.len().saturating_sub(limit);
        state.logs.iter().skip(skip).cloned().collect()
    }

    pub fn clear_logs(&self) -> Map<String, Value> {
        let mut state = self.lock_state();
        state.logs.clear();
        let through_id = state.log_seq;
        state.cleared_through = Some(through_id);
        let mut watermark = Map::new();
        watermark.insert("boot_id".to_owned(), Value::String(state.boot_id.clone()));
        watermark.insert("through_id".to_owned(), Value::from(through_id));
        for queue in state.subscribers.values() {
            queue.lock().log_watermark = Some(Value::Object(watermark.clone()));
        }
        watermark
    }

    pub fn live_progress_snapshot(&self) -> HashMap<i64, Map<String, Value>> {
        self.lock_state().live_progress.clone()
    }

    pub fn scheduler_status_snapshot(&self) -> HashMap<i64, Map<String, Value>> {
        self.lock_state().scheduler_status.clone()
    }

    pub fn scan_status_snapshot(&self) -> HashMap<i64, Map<String, Value>> {
        self.lock_state().scan_status.clone()
    }

    pub fn upload_rescale_timer_count(&self) -> usize {
        self.lock_state().upload_rescale_timers.len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_proc_net_dev_ignoring_loopback() {
        let dir = std::env::temp_dir().join(format!(
            "phdl-events-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("net_dev");
        std::fs::write(
            &path,
            "Inter-|   Receive                                                |  Transmit\n face |bytes    packets errs drop fifo frame compressed multicast|bytes    packets errs drop fifo colls carrier compressed\n    lo: 9000000    100    0    0    0     0          0         0  9000000    100    0    0    0     0       0          0\n  eth0: 100000000  50000  0    0    0     0          0         0  50000000  25000  0    0    0     0       0          0\n",
        )
        .unwrap();
        assert_eq!(
            read_linux_net_bytes(path.to_str().unwrap()),
            Some((100_000_000, 50_000_000))
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn overflow_resync_carries_latest_evicted_log_clear() {
        let bus = EventBus::new(500, str::to_owned);
        let queue = bus.subscribe();
        bus.emit_log("INFO", "old", None);
        let mark = bus.clear_logs();
        bus.broadcast("logs_cleared", Value::Object(mark.clone()));
        for _ in 0..=SUBSCRIBER_QUEUE_MAXSIZE {
            bus.broadcast("overview_changed", json!({}));
        }
        bus.emit_log("INFO", "new", None);
        let packets: Vec<_> = std::iter::from_fn(|| queue.try_pop()).collect();
        assert!(!packets.iter().any(|event| event["type"] == "logs_cleared"));
        let sync = packets
            .iter()
            .find(|event| event["type"] == "resync_required")
            .unwrap();
        assert_eq!(sync["data"], Value::Object(mark));
        assert_eq!(sync["data"]["through_id"], 1);
    }

    #[tokio::test]
    async fn subscriber_queue_drops_telemetry_and_coalesces_resync() {
        let q = SubscriberQueue::new();
        for i in 0..520 {
            q.publish(json!({"type": "log", "data": {"id": i}}));
        }
        assert_eq!(q.len(), SUBSCRIBER_QUEUE_MAXSIZE);
        // Droppable telemetry is ignored when full.
        q.publish(json!({"type": "item_progress", "data": {"job_id": 1, "item_id": 2}}));
        assert_eq!(q.len(), SUBSCRIBER_QUEUE_MAXSIZE);
        // Cleared markers are non-droppable control packets and evict telemetry.
        q.publish(
            json!({"type": "item_progress", "data": {"job_id": 1, "item_id": 2, "cleared": true}}),
        );
        let packets: Vec<Value> = std::iter::from_fn(|| q.try_pop()).collect();
        assert!(
            packets
                .iter()
                .any(|packet| packet["data"].get("cleared") == Some(&json!(true)))
        );

        let q = SubscriberQueue::new();
        for i in 0..520 {
            q.publish(json!({"type": "item_updated", "data": {"id": i}}));
        }
        let delivered: Vec<Value> = std::iter::from_fn(|| q.try_pop()).collect();
        let resync_count = delivered
            .iter()
            .filter(|packet| packet["type"] == "resync_required")
            .count();
        assert_eq!(resync_count, 1);
        assert_eq!(delivered.last().unwrap()["type"], json!("resync_required"));
    }

    #[test]
    fn public_job_item_masks_urls_and_detects_hls() {
        let item = json!({
            "id": 1,
            "download_url": "https://cdn.example/video.m3u8?token=secret",
            "temp_path": "",
            "video_format": ""
        });
        let public = public_job_item(item.as_object().unwrap());
        assert_eq!(public["download_url"], json!(""));
        assert_eq!(public["is_hls"], json!(true));

        let item = json!({
            "download_url": "https://cdn.example/video.mp4?token=secret",
            "temp_path": "/tmp/video.hls",
            "video_format": ""
        });
        assert_eq!(
            public_job_item(item.as_object().unwrap())["is_hls"],
            json!(true)
        );

        let item = json!({
            "download_url": "https://cdn.example/video.mp4",
            "temp_path": "/tmp/video.mp4",
            "video_format": "hls"
        });
        assert_eq!(
            public_job_item(item.as_object().unwrap())["is_hls"],
            json!(true)
        );
    }

    #[test]
    fn job_summary_elides_large_url_lists_and_caches_sites() {
        let bus = EventBus::default();
        let urls: Vec<String> = (0..65)
            .map(|index| {
                if index % 2 == 0 {
                    format!("https://www.pornhub.com/view_video.php?viewkey=v{index}")
                } else {
                    format!("https://xhamster.com/videos/x{index}")
                }
            })
            .collect();
        let job = json!({
            "id": 11,
            "params_json": json!({"urls": urls}).to_string(),
            "export_text": "export",
            "params": {"urls": urls, "batch_name": "big"}
        });
        let summary = bus.job_summary(job.as_object().unwrap());
        assert!(summary.get("params_json").is_none());
        assert!(summary.get("export_text").is_none());
        assert_eq!(summary["has_export_text"], json!(true));
        assert_eq!(summary["params"]["url_count"], json!(65));
        assert_eq!(
            summary["params"]["url_sites"],
            json!(["pornhub", "xhamster"])
        );
        assert!(summary["params"].get("urls").is_none());
    }

    #[tokio::test]
    async fn event_bus_caps_concurrent_upload_speeds() {
        use std::sync::atomic::{AtomicU64, Ordering};
        let mib = 1024.0_f64 * 1024.0;
        let clock = Arc::new(AtomicU64::new(0));
        let rx = Arc::new(AtomicU64::new(0));
        let tx = Arc::new(AtomicU64::new(0));
        let clock_c = clock.clone();
        let rx_c = rx.clone();
        let tx_c = tx.clone();
        let meter = NetTxRateMeter::with_reader_clock(
            Box::new(move || Some((rx_c.load(Ordering::SeqCst), tx_c.load(Ordering::SeqCst)))),
            Box::new(move || clock_c.load(Ordering::SeqCst) as f64 / 1000.0),
            2.0,
            0.5,
            0.2,
        );
        let bus = EventBus::with_options(
            500,
            |text| text.to_owned(),
            Some(meter),
            Some(Box::new(|| true)),
            0.04,
        );
        let sub = bus.subscribe();
        bus.emit_item_progress(
            1,
            10,
            10 * 1024 * 1024,
            100 * 1024 * 1024,
            80.0 * mib,
            "downloading",
        );
        clock.store(1000, Ordering::SeqCst);
        rx.store((80.0 * mib) as u64, Ordering::SeqCst);
        tx.store((61.6 * mib) as u64, Ordering::SeqCst);
        for item in [101, 102, 103] {
            bus.emit_item_progress(
                1,
                item,
                64 * 1024 * 1024,
                256 * 1024 * 1024,
                80.0 * mib,
                "uploading",
            );
        }
        let snap = bus.live_progress_snapshot();
        let total: f64 = [101, 102, 103]
            .iter()
            .map(|id| snap[id]["speed_bps"].as_f64().unwrap())
            .sum();
        assert!((total - 60.0 * mib).abs() / (60.0 * mib) < 0.01);
        assert_eq!(bus.upload_rescale_timer_count(), 1);
        tokio::time::sleep(Duration::from_millis(80)).await;
        assert_eq!(bus.upload_rescale_timer_count(), 0);
        let mut latest = HashMap::new();
        while let Some(event) = sub.try_pop() {
            if event["type"] == "item_progress" {
                latest.insert(
                    event["data"]["item_id"].as_i64().unwrap(),
                    event["data"]["speed_bps"].as_f64().unwrap(),
                );
            }
        }
        let total_latest: f64 = [101, 102, 103].iter().map(|id| latest[id]).sum();
        assert!((total_latest - 60.0 * mib).abs() / (60.0 * mib) < 0.01);
        bus.unsubscribe(&sub);
        assert_eq!(bus.subscriber_count(), 0);
    }
}
