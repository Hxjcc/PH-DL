//! High-speed async HLS downloader with fragment resume and lossless MP4 remuxing.
//!
//! Semantic port of `backend/app/services/hls_downloader.py`.

use std::collections::{BTreeSet, HashMap, VecDeque};
use std::fs::{File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, LazyLock, Mutex};
use std::time::{Duration, Instant};

use futures_util::StreamExt;
use regex::Regex;
use serde_json::{Map, Value};
use sha2::{Digest, Sha256};
use thiserror::Error;
use tokio::sync::{Notify, Semaphore};

use crate::config::SelectorSettings;
use crate::parsers::client::{CancelFlag, TaskHttpContext};
use crate::parsers::pornhub::video::{DetailFetchOptions, fetch_single_video_detail};
use crate::parsers::util::urljoin;
use crate::parsers::xhamster::video::parse_hls_master_variants;
use crate::services::downloader::{
    DiskReservationGuard, DiskSpaceError, DownloadDiskBudget, DownloadOutcome, LogCallback,
    playlist_resource, write_atomic_json,
};
use crate::services::filename::{
    is_valid_video_file, is_within_directory, looks_like_ts, normalized_quality,
    video_filename_base,
};
use crate::services::media_http::{
    self, DOWNLOAD_HEADERS, MediaHttpError, build_media_client, content_length_header,
};
use crate::services::subprocesses::{ProcessOptions, run_bounded_process};
use crate::urlsplit::urlsplit;

static MAP_URI_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r#"(?i)URI\s*=\s*"([^"]+)""#).expect("map uri regex must compile"));
static MAP_RANGE_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?i)(?:^|,)\s*BYTERANGE\s*=").expect("map range regex must compile")
});
static KEY_METHOD_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?i)METHOD\s*=\s*([A-Z0-9-]+)").expect("key method regex must compile")
});
static EXTINF_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"(?i)#EXTINF:\s*([0-9.]+)").expect("extinf regex must compile"));
static VIEWKEY_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"\A[A-Za-z0-9_-]{1,128}\z").expect("viewkey regex must compile"));

const AIOHTTP_ENGINE_NAME: &str = "aiohttp";
const AIOHTTP_MANIFEST_VERSION: i64 = 6;
const AIOHTTP_CHUNK_BYTES: usize = 256 * 1024;
const HLS_SPILL_COPY_BYTES: usize = 512 * 1024;
pub const HLS_JOB_BUFFER_BYTES: usize = 48 * 1024 * 1024;
const AIOHTTP_MAX_SEGMENT_BYTES: u64 = 64 * 1024 * 1024;
const MAX_PLAYLIST_BYTES: usize = 4 * 1024 * 1024;
const MAX_MANIFEST_BYTES: usize = 16_384;
const AIOHTTP_MANIFEST_FLUSH_SEGMENTS: usize = 16;
const AIOHTTP_MANIFEST_FLUSH_SECONDS: f64 = 4.0;
const META_FILENAMES: [&str; 2] = ["manifest.json", "manifest.json.tmp"];
const BAD_STREAM: &str = "invalid-stream.mp4";
const MAX_SEGMENT_RETRIES: usize = 4;
const REMUX_PROGRESS_POLL_INTERVAL: Duration = Duration::from_millis(350);
const REMUX_SPEED_WINDOW: Duration = Duration::from_secs(2);

pub type HlsProgressCallback = Arc<dyn Fn(u64, u64, f64, &str) + Send + Sync>;

pub fn is_hls_url(url: &str) -> bool {
    let raw = url.trim();
    if raw.is_empty() || !raw.to_lowercase().contains(".m3u8") {
        return false;
    }
    let path = urlsplit(raw)
        .map(|parsed| parsed.path.to_lowercase())
        .unwrap_or_default();
    path.ends_with(".m3u8") || path.contains(".m3u8")
}

#[derive(Debug, Clone)]
pub struct HlsMemoryBudget {
    inner: Arc<Mutex<HlsMemoryState>>,
}

#[derive(Debug)]
struct HlsMemoryState {
    max_bytes: usize,
    payload_limit: usize,
    used_bytes: usize,
    peak_bytes: usize,
}

impl Default for HlsMemoryBudget {
    fn default() -> Self {
        Self::new(HLS_JOB_BUFFER_BYTES, 0, 0)
    }
}

impl HlsMemoryBudget {
    pub fn new(max_bytes: usize, http_slots: usize, writers: usize) -> Self {
        let max_bytes = max_bytes.max(1);
        let deducted = http_slots
            .saturating_mul(AIOHTTP_CHUNK_BYTES)
            .saturating_add(writers.saturating_mul(HLS_SPILL_COPY_BYTES));
        let payload_limit = max_bytes.saturating_sub(deducted);
        Self {
            inner: Arc::new(Mutex::new(HlsMemoryState {
                max_bytes,
                payload_limit,
                used_bytes: 0,
                peak_bytes: 0,
            })),
        }
    }

    pub fn with_limit(max_bytes: usize) -> Self {
        Self::new(max_bytes, 0, 0)
    }

    pub fn max_bytes(&self) -> usize {
        self.lock().max_bytes
    }

    pub fn payload_limit(&self) -> usize {
        self.lock().payload_limit
    }

    pub fn used_bytes(&self) -> usize {
        self.lock().used_bytes
    }

    pub fn peak_bytes(&self) -> usize {
        self.lock().peak_bytes
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, HlsMemoryState> {
        self.inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    pub fn try_reserve(&self, size: usize) -> bool {
        let mut state = self.lock();
        if state.used_bytes.saturating_add(size) > state.payload_limit {
            return false;
        }
        state.used_bytes = state.used_bytes.saturating_add(size);
        state.peak_bytes = state.peak_bytes.max(state.used_bytes);
        true
    }

    pub fn release(&self, size: usize) {
        let mut state = self.lock();
        state.used_bytes = state.used_bytes.saturating_sub(size);
    }
}

struct HlsReservation {
    budget: Option<HlsMemoryBudget>,
    size: usize,
}

impl Drop for HlsReservation {
    fn drop(&mut self) {
        if let Some(budget) = self.budget.as_ref()
            && self.size > 0
        {
            budget.release(self.size);
        }
    }
}

struct HlsSegment {
    size: usize,
    data: Option<Vec<u8>>,
    spill: Option<PathBuf>,
    _reservation: HlsReservation,
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct HlsMediaPlaylist {
    pub init_url: Option<String>,
    pub segment_urls: Vec<String>,
    pub total_duration: f64,
    pub is_fmp4: bool,
    pub segment_durations: Vec<f64>,
    pub encrypted_method: String,
    /// Value advertised by `#EXT-X-PLAYLIST-TYPE` (normalized to uppercase).
    pub playlist_type: String,
    pub media_sequence: u64,
    pub discontinuity_sequence: u64,
    pub key_resource: String,
    pub is_master: bool,
    pub has_byterange: bool,
    pub has_separate_media: bool,
    pub has_multiple_maps: bool,
    pub has_map_byterange: bool,
    pub is_endlist: bool,
}

impl HlsMediaPlaylist {
    /// Whether the playlist explicitly advertises on-demand playback (`VOD` or `EVENT`).
    pub fn declares_on_demand(&self) -> bool {
        matches!(self.playlist_type.as_str(), "VOD" | "EVENT")
    }
}

/// How an HLS playlist response relates to what the HLS downloader can consume.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HlsMediaPlaylistClass {
    /// Complete on-demand media playlist (`#EXT-X-ENDLIST` present).
    Complete,
    /// Advertises `#EXT-X-PLAYLIST-TYPE:VOD`/`EVENT` but lacks `#EXT-X-ENDLIST`.
    TruncatedVod,
    /// No on-demand advertisement and no `#EXT-X-ENDLIST` (unsupported live stream).
    Live,
    /// Not a downloadable media playlist (master, unsupported feature, empty, malformed).
    Unsupported,
}

pub fn parse_hls_media_playlist(m3u8_text: &str, base_url: &str) -> HlsMediaPlaylist {
    let mut init_url: Option<String> = None;
    let mut segments: Vec<String> = Vec::new();
    let mut durations: Vec<f64> = Vec::new();
    let mut pending_duration: Option<f64> = None;
    let mut total_duration = 0.0f64;
    let mut encrypted_method = String::new();
    let mut media_sequence = 0u64;
    let mut discontinuity_sequence = 0u64;
    let mut key_resource = String::new();
    let mut playlist_type = String::new();
    let mut is_master = false;
    let mut has_byterange = false;
    let mut has_separate_media = false;
    let mut has_multiple_maps = false;
    let mut has_map_byterange = false;
    let mut is_endlist = false;

    for raw_line in m3u8_text.lines() {
        let line = raw_line.trim();
        if line.is_empty() {
            continue;
        }
        if line.starts_with("#EXT-X-STREAM-INF:") {
            is_master = true;
            continue;
        }
        if line.starts_with("#EXT-X-BYTERANGE:") {
            has_byterange = true;
            continue;
        }
        if line.starts_with("#EXT-X-MEDIA:") {
            has_separate_media = true;
            continue;
        }
        if let Some(attrs) = line.strip_prefix("#EXT-X-MAP:") {
            has_map_byterange |= MAP_RANGE_RE.is_match(attrs);
            if let Some(captures) = MAP_URI_RE.captures(attrs)
                && let Some(uri) = captures.get(1)
            {
                let next_init = urljoin(base_url, uri.as_str().trim());
                if let Some(existing) = init_url.as_ref()
                    && existing != &next_init
                {
                    has_multiple_maps = true;
                }
                init_url = Some(next_init);
            }
            continue;
        }
        if line == "#EXT-X-ENDLIST" {
            is_endlist = true;
            continue;
        }
        if let Some(value) = line.strip_prefix("#EXT-X-PLAYLIST-TYPE:") {
            let normalized = value.trim().to_ascii_uppercase();
            if !normalized.is_empty() {
                playlist_type = normalized;
            }
            continue;
        }
        if let Some(value) = line.strip_prefix("#EXT-X-MEDIA-SEQUENCE:") {
            media_sequence = value.trim().parse::<u64>().unwrap_or(0);
            continue;
        }
        if let Some(value) = line.strip_prefix("#EXT-X-DISCONTINUITY-SEQUENCE:") {
            discontinuity_sequence = value.trim().parse::<u64>().unwrap_or(0);
            continue;
        }
        if line.starts_with("#EXT-X-KEY:") {
            if let Some(captures) = KEY_METHOD_RE.captures(line)
                && let Some(method) = captures.get(1)
            {
                let method = method.as_str().trim().to_ascii_uppercase();
                if !method.is_empty() && method != "NONE" {
                    encrypted_method = method;
                }
            }
            if let Some(captures) = MAP_URI_RE.captures(line)
                && let Some(uri) = captures.get(1)
            {
                let resolved = urljoin(base_url, uri.as_str().trim());
                key_resource = playlist_resource(&resolved);
            }
            continue;
        }
        if line.starts_with("#EXTINF:") {
            if let Some(captures) = EXTINF_RE.captures(line)
                && let Some(raw) = captures.get(1)
                && let Ok(value) = raw.as_str().parse::<f64>()
            {
                let dur = value.max(0.0);
                pending_duration = Some(dur);
                total_duration += dur;
            }
            continue;
        }
        if line.starts_with('#') {
            continue;
        }
        segments.push(urljoin(base_url, line));
        durations.push(pending_duration.unwrap_or(0.0));
        pending_duration = None;
    }

    let is_fmp4 = init_url.as_deref().is_some_and(|value| !value.is_empty())
        || segments.iter().take(3).any(|url| {
            let path = urlsplit(url)
                .map(|parsed| parsed.path.to_lowercase())
                .unwrap_or_default();
            [".m4s", ".mp4", ".cmfv", ".cmfa"]
                .iter()
                .any(|suffix| path.ends_with(suffix))
        });
    HlsMediaPlaylist {
        init_url,
        segment_urls: segments,
        total_duration,
        is_fmp4,
        segment_durations: durations,
        encrypted_method,
        playlist_type,
        media_sequence,
        discontinuity_sequence,
        key_resource,
        is_master,
        has_byterange,
        has_separate_media,
        has_multiple_maps,
        has_map_byterange,
        is_endlist,
    }
}

fn python_float_string(value: f64) -> String {
    if value.fract() == 0.0 && value.abs() < 1e16 {
        format!("{value:.1}")
    } else {
        format!("{value}")
    }
}

fn playlist_fingerprint(playlist: &HlsMediaPlaylist, playlist_key: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(playlist_key.as_bytes());
    hasher.update(format!("\nmedia_sequence={}", playlist.media_sequence).as_bytes());
    hasher.update(
        format!(
            "\ndiscontinuity_sequence={}",
            playlist.discontinuity_sequence
        )
        .as_bytes(),
    );
    hasher.update(format!("\nkey_resource={}", playlist.key_resource).as_bytes());
    hasher.update(playlist_resource(playlist.init_url.as_deref().unwrap_or("")).as_bytes());
    for (url, duration) in playlist
        .segment_urls
        .iter()
        .zip(playlist.segment_durations.iter())
    {
        hasher.update(
            format!(
                "\n{}\t{}",
                playlist_resource(url),
                python_float_string(*duration)
            )
            .as_bytes(),
        );
    }
    hex::encode(hasher.finalize())
}

pub fn media_dir_size(path: &Path) -> u64 {
    if !path.is_dir() {
        return 0;
    }
    let Ok(entries) = std::fs::read_dir(path) else {
        return 0;
    };
    let mut total = 0u64;
    for entry in entries.flatten() {
        let Ok(metadata) = entry.metadata() else {
            continue;
        };
        if !metadata.is_file() {
            continue;
        }
        let name = entry.file_name().to_string_lossy().into_owned();
        if META_FILENAMES.contains(&name.as_str())
            || name == BAD_STREAM
            || name.ends_with(".ytdl")
            || name.starts_with(".checkpoint-")
        {
            continue;
        }
        total = total.saturating_add(metadata.len());
    }
    total
}

fn find_downloaded_stream(hls_dir: &Path, prefix: &str) -> Option<PathBuf> {
    let preferred = hls_dir.join(format!("{prefix}.mp4"));
    if let Ok(metadata) = std::fs::metadata(&preferred)
        && metadata.is_file()
        && metadata.len() > 0
    {
        return Some(preferred);
    }
    let entries = std::fs::read_dir(hls_dir).ok()?;
    let mut candidates: Vec<(u64, PathBuf)> = Vec::new();
    let prefix_dot = format!("{prefix}.");
    for entry in entries.flatten() {
        let Ok(metadata) = entry.metadata() else {
            continue;
        };
        if !metadata.is_file() {
            continue;
        }
        let name = entry.file_name().to_string_lossy().into_owned();
        if META_FILENAMES.contains(&name.as_str())
            || name == "remuxed.mp4"
            || name.ends_with(".part")
            || name.ends_with(".tmp")
        {
            continue;
        }
        if name.starts_with(&prefix_dot) && metadata.len() > 0 {
            candidates.push((metadata.len(), entry.path()));
        }
    }
    candidates.sort_by_key(|entry| std::cmp::Reverse(entry.0));
    candidates.into_iter().next().map(|(_, path)| path)
}

fn recreate_hls_dir(hls_dir: &Path) -> std::io::Result<()> {
    let bad = hls_dir.join(BAD_STREAM);
    if bad.is_file() {
        if let Ok(entries) = std::fs::read_dir(hls_dir) {
            for entry in entries.flatten() {
                let path = entry.path();
                if path.file_name().is_some_and(|name| name == BAD_STREAM) {
                    continue;
                }
                if path.is_file() {
                    let _ = std::fs::remove_file(path);
                }
            }
        }
    } else if hls_dir.is_dir() {
        let _ = std::fs::remove_dir_all(hls_dir);
    }
    std::fs::create_dir_all(hls_dir)
}

fn remove_spilled_segments(hls_dir: &Path) {
    if let Ok(entries) = std::fs::read_dir(hls_dir) {
        for entry in entries.flatten() {
            let name = entry.file_name().to_string_lossy().into_owned();
            if name.starts_with("seg_") && name.ends_with(".tmp") {
                let _ = std::fs::remove_file(entry.path());
            }
        }
    }
}

pub fn read_hls_manifest(hls_dir: &Path) -> Option<Value> {
    let manifest_path = hls_dir.join("manifest.json");
    let before = std::fs::symlink_metadata(&manifest_path).ok()?;
    if before.file_type().is_symlink()
        || !before.file_type().is_file()
        || before.len() > MAX_MANIFEST_BYTES as u64
    {
        return None;
    }
    let mut options = OpenOptions::new();
    options.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK);
    }
    let file = options.open(&manifest_path).ok()?;
    let opened = file.metadata().ok()?;
    if !opened.is_file() || opened.len() > MAX_MANIFEST_BYTES as u64 {
        return None;
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        if before.dev() != opened.dev() || before.ino() != opened.ino() {
            return None;
        }
    }
    let mut raw = Vec::new();
    Read::by_ref(&mut &file)
        .take(MAX_MANIFEST_BYTES as u64 + 1)
        .read_to_end(&mut raw)
        .ok()?;
    if raw.len() > MAX_MANIFEST_BYTES {
        return None;
    }
    let data: Value = serde_json::from_slice(&raw).ok()?;
    data.is_object().then_some(data)
}

pub fn write_hls_manifest_atomic(hls_dir: &Path, meta: &Value) -> std::io::Result<()> {
    write_atomic_json(&hls_dir.join("manifest.json"), meta)
}

#[derive(Debug, Clone, Default)]
struct HlsAioOutcome {
    ok: bool,
    cancelled: bool,
    non_retryable: bool,
    playlist_fallback_needed: bool,
    expired_code: Option<u16>,
    error: String,
    disk_error: Option<DiskSpaceError>,
}

enum HlsPlaylistIssue {
    NotHls,
    Encrypted(String),
    SeparateMedia,
    Byterange,
    MultipleMaps,
    TruncatedVod,
    LiveStream,
    NoSegments,
}

impl HlsPlaylistIssue {
    fn into_aio_outcome(self) -> HlsAioOutcome {
        match self {
            Self::NotHls => HlsAioOutcome {
                error: "非标准 HLS 媒体清单".to_owned(),
                non_retryable: true,
                playlist_fallback_needed: true,
                ..HlsAioOutcome::default()
            },
            Self::Encrypted(method) => HlsAioOutcome {
                error: format!("暂不支持加密 HLS 流 ({method})"),
                non_retryable: true,
                ..HlsAioOutcome::default()
            },
            Self::SeparateMedia => HlsAioOutcome {
                error: "暂不支持音视频分离的 HLS 流".to_owned(),
                non_retryable: true,
                ..HlsAioOutcome::default()
            },
            Self::Byterange => HlsAioOutcome {
                error: "暂不支持 BYTERANGE 分片 HLS 流".to_owned(),
                non_retryable: true,
                ..HlsAioOutcome::default()
            },
            Self::MultipleMaps => HlsAioOutcome {
                error: "暂不支持多段初始化头 HLS 流".to_owned(),
                non_retryable: true,
                ..HlsAioOutcome::default()
            },
            Self::TruncatedVod => HlsAioOutcome {
                error: "HLS 点播清单声明为 VOD/EVENT 但缺少结束标记（清单可能被截断）".to_owned(),
                non_retryable: true,
                playlist_fallback_needed: true,
                ..HlsAioOutcome::default()
            },
            Self::LiveStream => HlsAioOutcome {
                error: "暂不支持直播流或缺少结束标记的 HLS 流".to_owned(),
                non_retryable: true,
                ..HlsAioOutcome::default()
            },
            Self::NoSegments => HlsAioOutcome {
                error: "HLS 播放清单中未找到分片地址".to_owned(),
                playlist_fallback_needed: true,
                ..HlsAioOutcome::default()
            },
        }
    }
}

/// Parse and validate one playlist response using the downloader's rules.
///
/// Master playlists are returned as-is so the caller can pick a variant; every
/// other issue maps to a concrete rejection reason shared by download validation
/// and parser-side line probing.
fn inspect_hls_playlist(
    m3u8_text: &str,
    base_url: &str,
) -> Result<HlsMediaPlaylist, HlsPlaylistIssue> {
    let upper = m3u8_text.to_uppercase();
    if !upper.contains("#EXTM3U") && !upper.contains("#EXTINF") {
        return Err(HlsPlaylistIssue::NotHls);
    }
    let playlist = parse_hls_media_playlist(m3u8_text, base_url);
    if playlist.is_master {
        return Ok(playlist);
    }
    if !playlist.encrypted_method.is_empty() {
        return Err(HlsPlaylistIssue::Encrypted(playlist.encrypted_method));
    }
    if playlist.has_separate_media {
        return Err(HlsPlaylistIssue::SeparateMedia);
    }
    if playlist.has_byterange || playlist.has_map_byterange {
        return Err(HlsPlaylistIssue::Byterange);
    }
    if playlist.has_multiple_maps {
        return Err(HlsPlaylistIssue::MultipleMaps);
    }
    if !playlist.is_endlist {
        return Err(if playlist.declares_on_demand() {
            HlsPlaylistIssue::TruncatedVod
        } else {
            HlsPlaylistIssue::LiveStream
        });
    }
    if playlist.segment_urls.is_empty() {
        return Err(HlsPlaylistIssue::NoSegments);
    }
    Ok(playlist)
}

/// Classify a playlist response using the same rules as the HLS downloader.
///
/// Parser-side line probes can call this to avoid selecting truncated VOD
/// manifests or unsupported live streams before starting a download.
pub fn classify_hls_media_playlist(m3u8_text: &str, base_url: &str) -> HlsMediaPlaylistClass {
    match inspect_hls_playlist(m3u8_text, base_url) {
        Ok(playlist) if !playlist.is_master => HlsMediaPlaylistClass::Complete,
        Ok(_) => HlsMediaPlaylistClass::Unsupported,
        Err(HlsPlaylistIssue::TruncatedVod) => HlsMediaPlaylistClass::TruncatedVod,
        Err(HlsPlaylistIssue::LiveStream) => HlsMediaPlaylistClass::Live,
        Err(_) => HlsMediaPlaylistClass::Unsupported,
    }
}

fn parse_and_fingerprint_playlist(
    m3u8_text: &str,
    effective_url: &str,
) -> Result<
    (
        HlsMediaPlaylist,
        String,
        Vec<crate::parsers::xhamster::video::HlsVariant>,
    ),
    HlsAioOutcome,
> {
    let playlist = inspect_hls_playlist(m3u8_text, effective_url)
        .map_err(HlsPlaylistIssue::into_aio_outcome)?;
    if playlist.is_master {
        return Ok((
            playlist,
            String::new(),
            parse_hls_master_variants(m3u8_text, effective_url),
        ));
    }
    let playlist_key = playlist_resource(effective_url);
    let playlist_id = playlist_fingerprint(&playlist, &playlist_key);
    Ok((playlist, playlist_id, Vec::new()))
}

fn corrupt_input(error: &str) -> bool {
    let message = error.to_lowercase();
    if [
        "no space left",
        "disk quota",
        "permission denied",
        "no such file",
        "input/output error",
        "not found: ffmpeg",
        "未找到 ffmpeg",
        "磁盘空间不足",
        "已取消",
    ]
    .iter()
    .any(|reason| message.contains(reason))
    {
        return false;
    }
    [
        "moov atom not found",
        "invalid data found when processing input",
        "error opening input",
    ]
    .iter()
    .any(|reason| message.contains(reason))
}

async fn run_ffmpeg(cmd: &[String], cancel: &CancelFlag, timeout: Duration) -> (i32, String) {
    let options = ProcessOptions {
        timeout: Some(timeout),
        cancel: Some(cancel.clone()),
        capture_stdout: false,
        ..ProcessOptions::default()
    };
    match run_bounded_process(cmd, options).await {
        Ok(output) => {
            if output.exit_code == 130 {
                (130, "已取消".to_owned())
            } else if output.exit_code == 124 {
                (124, "ffmpeg 封装超时".to_owned())
            } else {
                (output.exit_code, output.stderr)
            }
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            (127, "未找到 ffmpeg 可执行文件".to_owned())
        }
        Err(error) => (1, format!("启动 ffmpeg 失败: {error}")),
    }
}

async fn file_is_file(path: &Path) -> bool {
    tokio::fs::metadata(path)
        .await
        .is_ok_and(|metadata| metadata.is_file())
}

async fn run_ffmpeg_with_progress<F>(
    cmd: &[String],
    output_path: &Path,
    total_bytes: u64,
    cancel: &CancelFlag,
    timeout: Duration,
    on_progress: &F,
) -> (i32, String)
where
    F: Fn(u64, u64, f64),
{
    let ffmpeg_fut = run_ffmpeg(cmd, cancel, timeout);
    tokio::pin!(ffmpeg_fut);

    let mut poll_interval = tokio::time::interval(REMUX_PROGRESS_POLL_INTERVAL);
    poll_interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    // Skip the immediate 0ms tick so ffmpeg has time to create the output file.
    poll_interval.tick().await;

    let mut samples: VecDeque<(Instant, u64)> = VecDeque::new();
    samples.push_back((Instant::now(), 0));
    let mut last_emitted_written: u64 = 0;
    let mut last_emitted_speed: f64 = 0.0;

    loop {
        tokio::select! {
            biased;
            result = &mut ffmpeg_fut => return result,
            _ = poll_interval.tick() => {
                if cancel.is_cancelled() {
                    continue;
                }
                let written = tokio::fs::metadata(output_path)
                    .await
                    .ok()
                    .filter(|meta| meta.is_file())
                    .map(|meta| meta.len())
                    .unwrap_or(0);
                let clamped = if total_bytes > 0 {
                    written.min(total_bytes)
                } else {
                    written
                };
                let now = Instant::now();
                samples.push_back((now, written));
                while samples.len() > 2
                    && now.duration_since(samples[1].0) >= REMUX_SPEED_WINDOW
                {
                    samples.pop_front();
                }
                let speed = if let Some(&(t0, b0)) = samples.front() {
                    let elapsed = now.duration_since(t0).as_secs_f64();
                    if elapsed >= 0.2 {
                        written.saturating_sub(b0) as f64 / elapsed
                    } else {
                        0.0
                    }
                } else {
                    0.0
                };
                if clamped > 0
                    || speed > 0.0
                    || last_emitted_written > 0
                    || last_emitted_speed > 0.0
                {
                    let speed_changed = (speed - last_emitted_speed).abs() >= 1024.0
                        || (speed == 0.0 && last_emitted_speed > 0.0);
                    if clamped != last_emitted_written || speed_changed {
                        on_progress(clamped, total_bytes, speed);
                        last_emitted_written = clamped;
                        last_emitted_speed = speed;
                    }
                }
            }
        }
    }
}

async fn remux_stream_to_mp4<F>(
    ffmpeg_bin: &str,
    input_path: &Path,
    output_path: &Path,
    is_ts: bool,
    total_bytes: u64,
    cancel: &CancelFlag,
    on_progress: F,
) -> (bool, String)
where
    F: Fn(u64, u64, f64),
{
    let mut base: Vec<String> = vec![
        ffmpeg_bin.to_owned(),
        "-hide_banner".to_owned(),
        "-loglevel".to_owned(),
        "error".to_owned(),
        "-y".to_owned(),
        "-protocol_whitelist".to_owned(),
        "file,pipe".to_owned(),
        "-i".to_owned(),
        input_path.to_string_lossy().into_owned(),
        "-c".to_owned(),
        "copy".to_owned(),
    ];
    let mut output_args: Vec<String> = vec![output_path.to_string_lossy().into_owned()];
    if is_ts {
        let mut cmd = base.clone();
        cmd.extend(["-bsf:a".to_owned(), "aac_adtstoasc".to_owned()]);
        cmd.extend(output_args.clone());
        let (rc, stderr) = run_ffmpeg_with_progress(
            &cmd,
            output_path,
            total_bytes,
            cancel,
            Duration::from_secs(600),
            &on_progress,
        )
        .await;
        if rc == 0 && file_is_file(output_path).await {
            return (true, String::new());
        }
        if rc == 130 || cancel.is_cancelled() {
            return (false, "已取消".to_owned());
        }
        let _ = tokio::fs::remove_file(output_path).await;
        on_progress(0, total_bytes, 0.0);
        let _ = stderr;
    }
    base.append(&mut output_args);
    let (rc, stderr) = run_ffmpeg_with_progress(
        &base,
        output_path,
        total_bytes,
        cancel,
        Duration::from_secs(600),
        &on_progress,
    )
    .await;
    if rc == 0 && file_is_file(output_path).await {
        return (true, String::new());
    }
    if rc == 130 || cancel.is_cancelled() {
        return (false, "已取消".to_owned());
    }
    if stderr.trim().is_empty() {
        (false, format!("ffmpeg 封装失败 (exit={rc})"))
    } else {
        (false, stderr)
    }
}

fn find_in_path(program: &str) -> Option<String> {
    let path = std::env::var_os("PATH")?;
    for dir in std::env::split_paths(&path) {
        let candidate = dir.join(program);
        if let Ok(metadata) = std::fs::metadata(&candidate)
            && metadata.is_file()
        {
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                if metadata.permissions().mode() & 0o111 == 0 {
                    continue;
                }
            }
            return Some(candidate.to_string_lossy().into_owned());
        }
    }
    None
}

#[derive(Clone)]
pub struct HlsDownloadOptions {
    pub parse_ctx: Option<Arc<TaskHttpContext>>,
    pub selectors: SelectorSettings,
    pub viewkey: String,
    pub title: String,
    pub playlist_url: String,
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
    pub segment_concurrency: usize,
    pub max_buffer_bytes: u64,
    pub segment_semaphore: Option<Arc<Semaphore>>,
    pub remux_semaphore: Option<Arc<Semaphore>>,
    pub memory_budget: Option<HlsMemoryBudget>,
    pub spill_to_disk: bool,
    pub retry_delay_base: f64,
    pub retry_delay_max: f64,
    pub request_timeout: Option<f64>,
    pub min_file_size_bytes: u64,
    pub cancel_event: Option<CancelFlag>,
    pub on_progress: Option<HlsProgressCallback>,
    pub on_log: Option<LogCallback>,
    pub ffmpeg_bin: Option<String>,
}

impl Default for HlsDownloadOptions {
    fn default() -> Self {
        Self {
            parse_ctx: None,
            selectors: SelectorSettings::default(),
            viewkey: String::new(),
            title: String::new(),
            playlist_url: String::new(),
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
            segment_concurrency: 10,
            max_buffer_bytes: 16 * 1024 * 1024,
            segment_semaphore: None,
            remux_semaphore: None,
            memory_budget: None,
            spill_to_disk: false,
            retry_delay_base: 2.0,
            retry_delay_max: 10.0,
            request_timeout: None,
            min_file_size_bytes: 10_240,
            cancel_event: None,
            on_progress: None,
            on_log: None,
            ffmpeg_bin: None,
        }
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

async fn wait_stop_or_abort(stop: &CancelFlag, shared: &Arc<Mutex<HlsShared>>) {
    loop {
        if stop.is_cancelled() {
            return;
        }
        let abort = shared
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .abort;
        if abort {
            return;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

async fn wait_change(notify: &Notify, stop: &CancelFlag, shared: &Arc<Mutex<HlsShared>>) {
    let notified = notify.notified();
    tokio::pin!(notified);
    notified.as_mut().enable();
    if stop.is_cancelled()
        || shared
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .abort
    {
        return;
    }
    tokio::select! {
        _ = &mut notified => {},
        _ = wait_stop_or_abort(stop, shared) => {},
        _ = tokio::time::sleep(Duration::from_millis(50)) => {},
    }
}

async fn cancellable_future<T>(
    stop: &CancelFlag,
    future: impl std::future::Future<Output = T>,
) -> Option<T> {
    if stop.is_cancelled() {
        return None;
    }
    tokio::pin!(future);
    tokio::select! {
        result = &mut future => Some(result),
        _ = stop.cancelled() => None,
    }
}

async fn cancellable_sleep(stop: &CancelFlag, seconds: f64) -> bool {
    if stop.is_cancelled() {
        return false;
    }
    if seconds <= 0.0 {
        return !stop.is_cancelled();
    }
    tokio::select! {
        _ = tokio::time::sleep(Duration::from_secs_f64(seconds)) => true,
        _ = stop.cancelled() => false,
    }
}

struct HlsShared {
    next_fetch_idx: usize,
    ready_buffers: HashMap<usize, HlsSegment>,
    ready_buffered_bytes: u64,
    ready_buffered_duration: f64,
    in_flight_bytes: u64,
    stream_bytes: u64,
    completed_segments: usize,
    next_write_idx: usize,
    abort: bool,
    fatal_outcome: Option<HlsAioOutcome>,
    speed_window: VecDeque<(f64, u64)>,
    speed_window_bytes: u64,
    last_tick_at: f64,
    best_reported_bytes: u64,
    started: Instant,
    init_bytes: u64,
    init_written: bool,
}

struct HlsProgressMeta {
    has_durations: bool,
    prefix_dur: Vec<f64>,
    total_duration: f64,
    total_segments: usize,
}

fn record_speed_delta(
    shared: &Arc<Mutex<HlsShared>>,
    meta: &HlsProgressMeta,
    delta: u64,
    force_tick: bool,
    on_tick: &Arc<dyn Fn(u64, u64, f64) + Send + Sync>,
) {
    let mut state = shared
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let now = state.started.elapsed().as_secs_f64();
    if delta > 0 {
        if let Some(last) = state.speed_window.back_mut() {
            if now - last.0 < 0.1 {
                last.1 = last.1.saturating_add(delta);
            } else {
                state.speed_window.push_back((now, delta));
            }
        } else {
            state.speed_window.push_back((now, delta));
        }
        state.speed_window_bytes = state.speed_window_bytes.saturating_add(delta);
    }
    let cutoff = now - 2.0;
    while let Some(front) = state.speed_window.front() {
        if front.0 < cutoff {
            if let Some((_, old)) = state.speed_window.pop_front() {
                state.speed_window_bytes = state.speed_window_bytes.saturating_sub(old);
            }
        } else {
            break;
        }
    }
    if !force_tick && state.last_tick_at > 0.0 && (now - state.last_tick_at) < 0.25 {
        return;
    }
    let reported_dl = state
        .best_reported_bytes
        .max(state.stream_bytes.saturating_add(state.in_flight_bytes));
    state.best_reported_bytes = reported_dl;
    let done_count = state.next_write_idx + state.ready_buffers.len();
    let known_done_bytes = state
        .stream_bytes
        .saturating_add(state.ready_buffered_bytes);
    let est_total: u64 = if state.completed_segments >= meta.total_segments {
        reported_dl.max(state.stream_bytes)
    } else if done_count > 0 && known_done_bytes > 0 {
        let raw_est: u64 = if meta.has_durations {
            let done_dur = meta
                .prefix_dur
                .get(state.completed_segments)
                .copied()
                .unwrap_or(0.0)
                + state.ready_buffered_duration;
            if done_dur > 0.0 {
                let media_done = known_done_bytes.saturating_sub(state.init_bytes) as f64;
                let raw = state.init_bytes as f64 + (media_done / done_dur) * meta.total_duration;
                raw.max(0.0) as u64
            } else {
                ((known_done_bytes as f64 / done_count as f64) * meta.total_segments as f64) as u64
            }
        } else {
            ((known_done_bytes as f64 / done_count as f64) * meta.total_segments as f64) as u64
        };
        // `reported_dl` includes `in_flight_bytes` from up to `next_fetch_idx`
        // started segments. Prevent a tiny early segment from clamping
        // `est_total` down to `reported_dl + 1` (which would spike progress to
        // 99.9% right at the start of an HLS download and then drop sharply).
        let started_count = state
            .next_fetch_idx
            .max(done_count)
            .min(meta.total_segments);
        let max_ratio = if meta.has_durations && meta.total_duration > 0.0 {
            let started_dur = meta
                .prefix_dur
                .get(started_count)
                .copied()
                .unwrap_or(meta.total_duration);
            (started_dur / meta.total_duration).clamp(0.01, 0.99)
        } else if meta.total_segments > 0 {
            (started_count as f64 / meta.total_segments as f64).clamp(0.01, 0.99)
        } else {
            0.99
        };
        let floor_est = ((reported_dl as f64) / max_ratio).ceil().max(0.0) as u64;
        reported_dl.saturating_add(1).max(floor_est).max(raw_est)
    } else {
        0
    };
    let speed_bps = if let Some(front) = state.speed_window.front() {
        let span = (now - front.0).max(0.25);
        (state.speed_window_bytes as f64 / span).max(0.0)
    } else {
        0.0
    };
    state.last_tick_at = now;
    drop(state);
    on_tick(reported_dl, est_total, speed_bps);
}

struct InFlightGuard {
    shared: Arc<Mutex<HlsShared>>,
    notify: Arc<Notify>,
    amount: u64,
}

impl InFlightGuard {
    fn add(&mut self, amount: u64) {
        self.amount = self.amount.saturating_add(amount);
        let mut state = self
            .shared
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        state.in_flight_bytes = state.in_flight_bytes.saturating_add(amount);
    }

    fn disarm(&mut self) {
        self.amount = 0;
    }
}

impl Drop for InFlightGuard {
    fn drop(&mut self) {
        if self.amount == 0 {
            return;
        }
        let mut state = self
            .shared
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        state.in_flight_bytes = state.in_flight_bytes.saturating_sub(self.amount);
        drop(state);
        self.notify.notify_waiters();
    }
}

#[derive(Debug, Error)]
enum HlsWriteError {
    #[error("{0}")]
    Disk(DiskSpaceError),
    #[error("{0}")]
    Io(std::io::Error),
}

async fn write_spill_chunk<B>(
    file: &Arc<Mutex<File>>,
    guard: &DiskReservationGuard,
    data: B,
) -> Result<B, HlsWriteError>
where
    B: AsRef<[u8]> + Send + 'static,
{
    let file = file.clone();
    let guard = guard.clone();
    match tokio::task::spawn_blocking(move || -> Result<B, HlsWriteError> {
        let mut file_guard = file.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        let slice = data.as_ref();
        let ticket = guard
            .write_guard(slice.len() as u64)
            .map_err(HlsWriteError::Disk)?;
        file_guard.write_all(slice).map_err(HlsWriteError::Io)?;
        drop(ticket);
        Ok(data)
    })
    .await
    {
        Ok(result) => result,
        Err(error) => Err(HlsWriteError::Io(std::io::Error::other(format!(
            "spill write task failed: {error}"
        )))),
    }
}

async fn flush_hls_spill(
    file: &Arc<Mutex<File>>,
    guard: &DiskReservationGuard,
    pending: &mut Vec<u8>,
) -> Result<bool, HlsWriteError> {
    if pending.is_empty() {
        return Ok(false);
    }
    let buf = std::mem::take(pending);
    let mut returned = write_spill_chunk(file, guard, buf).await?;
    returned.clear();
    *pending = returned;
    Ok(true)
}

fn write_hls_segments_blocking(
    file: &Arc<Mutex<File>>,
    segments: Vec<HlsSegment>,
    guard: &DiskReservationGuard,
    flush: bool,
) -> Result<(), HlsWriteError> {
    let mut file_guard = file.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    let mut blocks: Vec<&[u8]> = Vec::new();
    let write_blocks = |file: &mut File, blocks: &mut Vec<&[u8]>, guard: &DiskReservationGuard| {
        let total: u64 = blocks.iter().map(|block| block.len() as u64).sum();
        let ticket = guard.write_guard(total).map_err(HlsWriteError::Disk)?;
        for block in blocks.drain(..) {
            file.write_all(block).map_err(HlsWriteError::Io)?;
        }
        drop(ticket);
        Ok::<(), HlsWriteError>(())
    };
    for segment in &segments {
        if let Some(data) = segment.data.as_deref() {
            blocks.push(data);
            continue;
        }
        if !blocks.is_empty() {
            write_blocks(&mut file_guard, &mut blocks, guard)?;
        }
        let Some(spill) = segment.spill.as_ref() else {
            continue;
        };
        let mut source = File::open(spill).map_err(HlsWriteError::Io)?;
        let mut copied = 0u64;
        let mut buffer = vec![0u8; HLS_SPILL_COPY_BYTES];
        loop {
            let read = source.read(&mut buffer).map_err(HlsWriteError::Io)?;
            if read == 0 {
                break;
            }
            copied = copied.saturating_add(read as u64);
            if copied > segment.size as u64 {
                break;
            }
            let ticket = guard
                .write_guard(read as u64)
                .map_err(HlsWriteError::Disk)?;
            file_guard
                .write_all(&buffer[..read])
                .map_err(HlsWriteError::Io)?;
            drop(ticket);
        }
        if copied != segment.size as u64 {
            return Err(HlsWriteError::Io(std::io::Error::other(
                "HLS 临时分片大小已变化",
            )));
        }
        let _ = std::fs::remove_file(spill);
    }
    if !blocks.is_empty() {
        let total: u64 = blocks.iter().map(|block| block.len() as u64).sum();
        let ticket = guard.write_guard(total).map_err(HlsWriteError::Disk)?;
        for block in blocks.drain(..) {
            file_guard.write_all(block).map_err(HlsWriteError::Io)?;
        }
        drop(ticket);
        if flush {
            file_guard.flush().map_err(HlsWriteError::Io)?;
        }
    } else if flush {
        file_guard.flush().map_err(HlsWriteError::Io)?;
    }
    Ok(())
}

struct HlsManifestInfo {
    hls_dir: PathBuf,
    viewkey: String,
    quality: String,
    total_segments: usize,
    playlist_id: String,
    playlist_resource: String,
    media_sequence: u64,
    discontinuity_sequence: u64,
    key_resource: String,
    is_fmp4: bool,
    last_saved: tokio::sync::Mutex<Option<Value>>,
}

fn build_manifest_meta(info: &HlsManifestInfo, shared: &Arc<Mutex<HlsShared>>) -> Value {
    let state = shared
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let mut map = Map::new();
    map.insert(
        "engine".to_owned(),
        Value::String(AIOHTTP_ENGINE_NAME.to_owned()),
    );
    map.insert("version".to_owned(), Value::from(AIOHTTP_MANIFEST_VERSION));
    map.insert("viewkey".to_owned(), Value::String(info.viewkey.clone()));
    map.insert("quality".to_owned(), Value::String(info.quality.clone()));
    map.insert(
        "segment_count".to_owned(),
        Value::from(info.total_segments as u64),
    );
    map.insert(
        "playlist_id".to_owned(),
        Value::String(info.playlist_id.clone()),
    );
    map.insert(
        "playlist_resource".to_owned(),
        Value::String(info.playlist_resource.clone()),
    );
    map.insert(
        "media_sequence".to_owned(),
        Value::from(info.media_sequence),
    );
    map.insert(
        "discontinuity_sequence".to_owned(),
        Value::from(info.discontinuity_sequence),
    );
    map.insert(
        "key_resource".to_owned(),
        Value::String(info.key_resource.clone()),
    );
    map.insert("is_fmp4".to_owned(), Value::Bool(info.is_fmp4));
    map.insert("init_written".to_owned(), Value::Bool(state.init_written));
    map.insert(
        "completed_segments".to_owned(),
        Value::from(state.completed_segments as u64),
    );
    map.insert("stream_bytes".to_owned(), Value::from(state.stream_bytes));
    Value::Object(map)
}

async fn save_manifest(
    info: &Arc<HlsManifestInfo>,
    shared: &Arc<Mutex<HlsShared>>,
) -> std::io::Result<()> {
    let snapshot = build_manifest_meta(info, shared);
    let mut last_saved = info.last_saved.lock().await;
    if last_saved.as_ref() == Some(&snapshot) {
        return Ok(());
    }
    let path = info.hls_dir.join("manifest.json");
    let snapshot_for_write = snapshot.clone();
    let result = spawn_io(move || write_atomic_json(&path, &snapshot_for_write)).await;
    result?;
    *last_saved = Some(snapshot);
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn attempt_fetch_segment(
    client: &wreq::Client,
    headers: &[(String, String)],
    site: Option<&str>,
    timeout: Duration,
    hls_dir: &Path,
    seg_url: &str,
    seg_idx: usize,
    stop: &CancelFlag,
    shared: &Arc<Mutex<HlsShared>>,
    notify: &Arc<Notify>,
    budget: Option<&HlsMemoryBudget>,
    max_buffer_bytes: u64,
    segment_semaphore: Option<&Arc<Semaphore>>,
    guard: &DiskReservationGuard,
    meta: &HlsProgressMeta,
    on_tick: &Arc<dyn Fn(u64, u64, f64) + Send + Sync>,
) -> SegmentAttempt {
    let mut permit = None;
    if let Some(semaphore) = segment_semaphore {
        if stop.is_cancelled()
            || shared
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .abort
        {
            return SegmentAttempt::Stopped;
        }
        let acquire = semaphore.acquire();
        tokio::pin!(acquire);
        tokio::select! {
            result = &mut acquire => {
                let Ok(acquired) = result else {
                    return SegmentAttempt::Stopped;
                };
                permit = Some(acquired);
            }
            _ = wait_stop_or_abort(stop, shared) => return SegmentAttempt::Stopped,
        }
    }
    let _permit = permit;
    let request = media_http::open_media_response(client, seg_url, headers, site, timeout);
    let result = tokio::select! {
        _ = wait_stop_or_abort(stop, shared) => return SegmentAttempt::Stopped,
        result = request => result,
    };
    let media = match result {
        Ok(media) => media,
        Err(error) => {
            return SegmentAttempt::Error(match error {
                MediaHttpError::Policy(message)
                | MediaHttpError::InvalidProxy(message)
                | MediaHttpError::Request(message) => message,
            });
        }
    };
    let response = media.response;
    let status = response.status().as_u16();
    if matches!(status, 403 | 410 | 472) {
        return SegmentAttempt::Expired(status, format!("HTTP {status}"));
    }
    if status != 200 {
        return SegmentAttempt::Error(format!("HTTP {status}"));
    }
    let encoding = response
        .headers()
        .get(wreq::header::CONTENT_ENCODING)
        .and_then(|value| value.to_str().ok())
        .unwrap_or("identity")
        .trim()
        .to_ascii_lowercase();
    if !matches!(encoding.as_str(), "" | "identity") {
        return SegmentAttempt::Error("HLS 分片使用了不支持的内容编码".to_owned());
    }
    let expected = content_length_header(response.headers());
    if let Some(expected) = expected
        && expected > AIOHTTP_MAX_SEGMENT_BYTES
    {
        return SegmentAttempt::Error("HLS 单个分片体积超出限制".to_owned());
    }
    let mut reservation = HlsReservation {
        budget: budget.cloned(),
        size: 0,
    };
    let mut buffer: Option<Vec<u8>> = None;
    let mut spill_path: Option<PathBuf> = None;
    let mut spill_file: Option<Arc<Mutex<File>>> = None;
    if budget.is_none() {
        buffer = Some(Vec::new());
    } else if let Some(expected) = expected.filter(|value| *value > 0)
        && budget.is_some_and(|budget| budget.try_reserve(expected as usize))
    {
        reservation.size = expected as usize;
        buffer = Some(Vec::with_capacity(expected as usize));
    } else {
        let path = hls_dir.join(format!("seg_{seg_idx:06}.tmp"));
        let open_path = path.clone();
        let opened = spawn_io(move || {
            let file = OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&open_path)?;
            Ok(Arc::new(Mutex::new(file)))
        })
        .await;
        match opened {
            Ok(file) => {
                spill_file = Some(file);
                spill_path = Some(path);
            }
            Err(error) => return SegmentAttempt::Error(error.to_string()),
        }
    }
    let mut in_flight = InFlightGuard {
        shared: shared.clone(),
        notify: notify.clone(),
        amount: 0,
    };
    let mut received = 0u64;
    let mut stream = response.bytes_stream();
    let mut aborted_chunk = false;
    let mut last_err: Option<String> = None;
    let spill_flush_threshold = expected
        .map(|value| value.min(AIOHTTP_CHUNK_BYTES as u64) as usize)
        .unwrap_or(AIOHTTP_CHUNK_BYTES)
        .max(1);
    let mut spill_pending: Vec<u8> = Vec::new();
    let mut spill_wrote_any = false;
    let stop_or_abort = wait_stop_or_abort(stop, shared);
    tokio::pin!(stop_or_abort);
    loop {
        let next = tokio::select! {
            item = tokio::time::timeout(timeout, stream.next()) => match item {
                Ok(item) => item,
                Err(_) => {
                    last_err = Some("HLS 分片读取超时".to_owned());
                    aborted_chunk = true;
                    break;
                }
            },
            _ = &mut stop_or_abort => {
                drop(spill_file.take());
                if let Some(path) = spill_path.take() {
                    let _ = spawn_io(move || std::fs::remove_file(&path).or(Ok(()))).await;
                }
                return SegmentAttempt::Stopped;
            }
        };
        let Some(item) = next else {
            break;
        };
        let bytes = match item {
            Ok(bytes) => bytes,
            Err(_) => {
                last_err = Some("分片连接中断".to_owned());
                aborted_chunk = true;
                break;
            }
        };
        if bytes.is_empty() {
            continue;
        }
        let n = bytes.len() as u64;
        let upper_limit = expected.unwrap_or(AIOHTTP_MAX_SEGMENT_BYTES);
        if received.saturating_add(n) > upper_limit {
            last_err = Some("HLS 分片超出声明大小或单分片限制".to_owned());
            aborted_chunk = true;
            break;
        }
        if let Some(file) = spill_file.as_ref() {
            let write_res: Result<(), HlsWriteError> = async {
                if (!spill_wrote_any || bytes.len() >= spill_flush_threshold)
                    && spill_pending.is_empty()
                {
                    let mut offset = 0usize;
                    while offset < bytes.len() {
                        let end = offset.saturating_add(AIOHTTP_CHUNK_BYTES).min(bytes.len());
                        write_spill_chunk(file, guard, bytes.slice(offset..end)).await?;
                        spill_wrote_any = true;
                        offset = end;
                    }
                    return Ok(());
                }
                if spill_pending.capacity() < spill_flush_threshold {
                    spill_pending
                        .reserve_exact(spill_flush_threshold.saturating_sub(spill_pending.len()));
                }
                let mut offset = 0usize;
                while offset < bytes.len() {
                    let remaining = bytes.len() - offset;
                    if spill_pending.is_empty() && remaining >= spill_flush_threshold {
                        let end = offset.saturating_add(AIOHTTP_CHUNK_BYTES).min(bytes.len());
                        write_spill_chunk(file, guard, bytes.slice(offset..end)).await?;
                        spill_wrote_any = true;
                        offset = end;
                        continue;
                    }
                    let take = spill_flush_threshold
                        .saturating_sub(spill_pending.len())
                        .min(remaining);
                    spill_pending.extend_from_slice(&bytes[offset..offset + take]);
                    offset += take;
                    if spill_pending.len() >= spill_flush_threshold {
                        flush_hls_spill(file, guard, &mut spill_pending).await?;
                        spill_wrote_any = true;
                    }
                }
                Ok(())
            }
            .await;
            match write_res {
                Ok(()) => {}
                Err(HlsWriteError::Disk(error)) => {
                    drop(spill_file.take());
                    if let Some(path) = spill_path.take() {
                        let _ = spawn_io(move || std::fs::remove_file(&path).or(Ok(()))).await;
                    }
                    return SegmentAttempt::Disk(error);
                }
                Err(HlsWriteError::Io(error)) => {
                    last_err = Some(error.to_string());
                    aborted_chunk = true;
                    break;
                }
            }
        } else if budget.is_some() {
            if let Some(buffer) = buffer.as_mut() {
                buffer.extend_from_slice(&bytes);
            }
        } else {
            let can_accept = {
                if seg_idx
                    > shared
                        .lock()
                        .unwrap_or_else(|poisoned| poisoned.into_inner())
                        .completed_segments
                {
                    loop {
                        if stop.is_cancelled()
                            || shared
                                .lock()
                                .unwrap_or_else(|poisoned| poisoned.into_inner())
                                .abort
                        {
                            drop(spill_file.take());
                            return SegmentAttempt::Stopped;
                        }
                        let allowed = {
                            let state = shared
                                .lock()
                                .unwrap_or_else(|poisoned| poisoned.into_inner());
                            state.in_flight_bytes.saturating_add(n) <= max_buffer_bytes
                                || seg_idx <= state.completed_segments
                        };
                        if allowed {
                            break true;
                        }
                        wait_change(notify, stop, shared).await;
                    }
                } else {
                    true
                }
            };
            if !can_accept {
                return SegmentAttempt::Stopped;
            }
            if let Some(buffer) = buffer.as_mut() {
                buffer.extend_from_slice(&bytes);
            }
        }
        received = received.saturating_add(n);
        in_flight.add(n);
        record_speed_delta(shared, meta, n, false, on_tick);
    }
    if aborted_chunk {
        drop(spill_file.take());
        if let Some(path) = spill_path.take() {
            let _ = spawn_io(move || std::fs::remove_file(&path).or(Ok(()))).await;
        }
        return SegmentAttempt::Error(last_err.unwrap_or_else(|| "HLS 分片下载失败".to_owned()));
    }
    let complete = received > 0 && expected.is_none_or(|value| received == value);
    if !complete {
        drop(spill_file.take());
        if let Some(path) = spill_path.take() {
            let _ = spawn_io(move || std::fs::remove_file(&path).or(Ok(()))).await;
        }
        return SegmentAttempt::Error(format!(
            "分片大小不完整 ({received}/{})",
            expected.unwrap_or(0)
        ));
    }
    if let Some(file) = spill_file.as_ref()
        && !spill_pending.is_empty()
    {
        match flush_hls_spill(file, guard, &mut spill_pending).await {
            Ok(_) => {}
            Err(HlsWriteError::Disk(error)) => {
                drop(spill_file.take());
                if let Some(path) = spill_path.take() {
                    let _ = spawn_io(move || std::fs::remove_file(&path).or(Ok(()))).await;
                }
                return SegmentAttempt::Disk(error);
            }
            Err(HlsWriteError::Io(error)) => {
                drop(spill_file.take());
                if let Some(path) = spill_path.take() {
                    let _ = spawn_io(move || std::fs::remove_file(&path).or(Ok(()))).await;
                }
                return SegmentAttempt::Error(error.to_string());
            }
        }
    }
    drop(spill_file.take());
    in_flight.disarm();
    SegmentAttempt::Segment(HlsSegment {
        size: received as usize,
        data: if spill_path.is_none() { buffer } else { None },
        spill: spill_path,
        _reservation: reservation,
    })
}

enum SegmentAttempt {
    Segment(HlsSegment),
    Expired(u16, String),
    Error(String),
    Stopped,
    Disk(DiskSpaceError),
}

#[derive(Clone)]
struct FetcherConfig {
    client: wreq::Client,
    headers: Arc<Vec<(String, String)>>,
    site: Option<String>,
    timeout: Duration,
    hls_dir: PathBuf,
    segment_urls: Arc<Vec<String>>,
    total_segments: usize,
    stop: CancelFlag,
    shared: Arc<Mutex<HlsShared>>,
    notify: Arc<Notify>,
    budget: Option<HlsMemoryBudget>,
    max_buffer_bytes: u64,
    meta: Arc<HlsProgressMeta>,
    on_tick: Arc<dyn Fn(u64, u64, f64) + Send + Sync>,
    segment_semaphore: Option<Arc<Semaphore>>,
    guard: DiskReservationGuard,
    window_size: usize,
}

async fn fetch_segment_with_retries(
    config: &FetcherConfig,
    seg_url: &str,
    seg_idx: usize,
) -> Result<(Option<HlsSegment>, Option<u16>, String), DiskSpaceError> {
    let mut last_err = String::new();
    for retry_idx in 0..=MAX_SEGMENT_RETRIES {
        let stopped = config.stop.is_cancelled()
            || config
                .shared
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .abort;
        if stopped {
            return Ok((None, None, String::new()));
        }
        let outcome = attempt_fetch_segment(
            &config.client,
            &config.headers,
            config.site.as_deref(),
            config.timeout,
            &config.hls_dir,
            seg_url,
            seg_idx,
            &config.stop,
            &config.shared,
            &config.notify,
            config.budget.as_ref(),
            config.max_buffer_bytes,
            config.segment_semaphore.as_ref(),
            &config.guard,
            &config.meta,
            &config.on_tick,
        )
        .await;
        match outcome {
            SegmentAttempt::Segment(segment) => {
                return Ok((Some(segment), None, String::new()));
            }
            SegmentAttempt::Expired(code, message) => {
                return Ok((None, Some(code), message));
            }
            SegmentAttempt::Stopped => {
                return Ok((None, None, String::new()));
            }
            SegmentAttempt::Disk(error) => return Err(error),
            SegmentAttempt::Error(message) => {
                last_err = message;
            }
        }
        if retry_idx < MAX_SEGMENT_RETRIES {
            let delay = (0.5 * 2f64.powi(retry_idx as i32)).min(4.0);
            let delay_fut = tokio::time::sleep(Duration::from_secs_f64(delay));
            tokio::pin!(delay_fut);
            tokio::select! {
                _ = &mut delay_fut => {},
                _ = wait_stop_or_abort(&config.stop, &config.shared) => {
                    return Ok((None, None, String::new()));
                }
            }
        }
    }
    Ok((
        None,
        None,
        if last_err.is_empty() {
            "分片下载失败".to_owned()
        } else {
            last_err
        },
    ))
}

async fn run_fetcher(config: FetcherConfig) {
    loop {
        {
            let state = config
                .shared
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            if state.abort || config.stop.is_cancelled() {
                return;
            }
        }
        loop {
            let notified = config.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            let proceed = {
                let state = config
                    .shared
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                if state.abort || config.stop.is_cancelled() {
                    return;
                }
                let window_blocked = state
                    .next_fetch_idx
                    .saturating_sub(state.completed_segments)
                    >= config.window_size;
                let buffer_blocked = config.budget.is_none()
                    && state.ready_buffered_bytes >= config.max_buffer_bytes
                    && state.next_fetch_idx > state.next_write_idx;
                if state.next_fetch_idx >= config.total_segments {
                    return;
                }
                !(window_blocked || buffer_blocked)
            };
            if proceed {
                break;
            }
            tokio::select! {
                _ = &mut notified => {},
                _ = wait_stop_or_abort(&config.stop, &config.shared) => return,
                _ = tokio::time::sleep(Duration::from_millis(50)) => {},
            }
        }
        let seg_idx = {
            let mut state = config
                .shared
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            if state.abort
                || config.stop.is_cancelled()
                || state.next_fetch_idx >= config.total_segments
            {
                return;
            }
            let idx = state.next_fetch_idx;
            state.next_fetch_idx += 1;
            idx
        };
        let seg_url = match config.segment_urls.get(seg_idx) {
            Some(url) => url.clone(),
            None => return,
        };
        let fetch_result = fetch_segment_with_retries(&config, &seg_url, seg_idx).await;
        match fetch_result {
            Err(disk_error) => {
                let mut state = config
                    .shared
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                if state.fatal_outcome.is_none() {
                    state.fatal_outcome = Some(HlsAioOutcome {
                        error: disk_error.message.clone(),
                        disk_error: Some(disk_error),
                        ..HlsAioOutcome::default()
                    });
                }
                state.abort = true;
                drop(state);
                config.notify.notify_waiters();
                return;
            }
            Ok((Some(data), _, _)) => {
                let mut state = config
                    .shared
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                state.ready_buffered_bytes =
                    state.ready_buffered_bytes.saturating_add(data.size as u64);
                if config.meta.has_durations {
                    let duration = config
                        .meta
                        .prefix_dur
                        .get(seg_idx + 1)
                        .copied()
                        .unwrap_or(0.0)
                        - config.meta.prefix_dur.get(seg_idx).copied().unwrap_or(0.0);
                    state.ready_buffered_duration += duration.max(0.0);
                }
                state.ready_buffers.insert(seg_idx, data);
                drop(state);
                config.notify.notify_waiters();
            }
            Ok((None, code, err_msg)) => {
                if !config.stop.is_cancelled() {
                    let mut state = config
                        .shared
                        .lock()
                        .unwrap_or_else(|poisoned| poisoned.into_inner());
                    if state.fatal_outcome.is_none() {
                        state.fatal_outcome = Some(HlsAioOutcome {
                            expired_code: code,
                            error: if err_msg.is_empty() {
                                format!("分片 {} 下载失败", seg_idx + 1)
                            } else {
                                err_msg
                            },
                            ..HlsAioOutcome::default()
                        });
                    }
                    state.abort = true;
                    drop(state);
                    config.notify.notify_waiters();
                }
                return;
            }
        }
    }
}

struct WriterConfig {
    file: Arc<Mutex<File>>,
    guard: DiskReservationGuard,
    manifest: Arc<HlsManifestInfo>,
    shared: Arc<Mutex<HlsShared>>,
    notify: Arc<Notify>,
    stop: CancelFlag,
    meta: Arc<HlsProgressMeta>,
    total_segments: usize,
    duration_of: Vec<f64>,
}

async fn run_writer(config: WriterConfig) {
    let mut next_write_idx = {
        let state = config
            .shared
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        state.next_write_idx
    };
    let mut last_manifest_seg = next_write_idx;
    let mut last_manifest_at = Instant::now();
    loop {
        if next_write_idx >= config.total_segments {
            break;
        }
        let (segments, batch_len, batch_duration, should_stop) = loop {
            let notified = config.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            {
                let mut state = config
                    .shared
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                if state.ready_buffers.contains_key(&next_write_idx) {
                    let mut segments = Vec::new();
                    let mut batch_len = 0u64;
                    let mut batch_duration = 0.0f64;
                    while let Some(segment) = state.ready_buffers.remove(&next_write_idx) {
                        batch_len = batch_len.saturating_add(segment.size as u64);
                        if config.meta.has_durations {
                            batch_duration += config
                                .duration_of
                                .get(next_write_idx)
                                .copied()
                                .unwrap_or(0.0);
                        }
                        segments.push(segment);
                        next_write_idx += 1;
                        state.next_write_idx = next_write_idx;
                    }
                    break (segments, batch_len, batch_duration, false);
                }
                if state.abort || config.stop.is_cancelled() {
                    break (Vec::new(), 0, 0.0, true);
                }
            }
            tokio::select! {
                _ = &mut notified => {},
                _ = wait_stop_or_abort(&config.stop, &config.shared) => {},
                _ = tokio::time::sleep(Duration::from_millis(50)) => {},
            }
        };
        if should_stop {
            break;
        }
        if segments.is_empty() {
            continue;
        }
        let now = Instant::now();
        let need_manifest = next_write_idx.saturating_sub(last_manifest_seg)
            >= AIOHTTP_MANIFEST_FLUSH_SEGMENTS
            || now.duration_since(last_manifest_at).as_secs_f64() >= AIOHTTP_MANIFEST_FLUSH_SECONDS
            || next_write_idx >= config.total_segments;
        let file = config.file.clone();
        let guard = config.guard.clone();
        let write_result = match tokio::task::spawn_blocking(move || {
            write_hls_segments_blocking(&file, segments, &guard, need_manifest)
        })
        .await
        {
            Ok(result) => result,
            Err(error) => Err(HlsWriteError::Io(std::io::Error::other(format!(
                "writer task failed: {error}"
            )))),
        };
        match write_result {
            Ok(()) => {}
            Err(HlsWriteError::Disk(error)) => {
                let mut state = config
                    .shared
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                if state.fatal_outcome.is_none() {
                    state.fatal_outcome = Some(HlsAioOutcome {
                        error: error.message.clone(),
                        disk_error: Some(error),
                        ..HlsAioOutcome::default()
                    });
                }
                state.abort = true;
                drop(state);
                config.notify.notify_waiters();
                break;
            }
            Err(HlsWriteError::Io(error)) => {
                let mut state = config
                    .shared
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                if state.fatal_outcome.is_none() {
                    state.fatal_outcome = Some(HlsAioOutcome {
                        error: format!("文件读写失败: {error}"),
                        ..HlsAioOutcome::default()
                    });
                }
                state.abort = true;
                drop(state);
                config.notify.notify_waiters();
                break;
            }
        }
        {
            let mut state = config
                .shared
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            state.ready_buffered_bytes = state.ready_buffered_bytes.saturating_sub(batch_len);
            state.ready_buffered_duration =
                (state.ready_buffered_duration - batch_duration).max(0.0);
            state.in_flight_bytes = state.in_flight_bytes.saturating_sub(batch_len);
            state.stream_bytes = state.stream_bytes.saturating_add(batch_len);
            state.completed_segments = next_write_idx;
            drop(state);
            config.notify.notify_waiters();
        }
        if need_manifest {
            let _ = save_manifest(&config.manifest, &config.shared).await;
            last_manifest_seg = next_write_idx;
            last_manifest_at = now;
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn download_hls_aiohttp(
    client: wreq::Client,
    playlist_url: &str,
    hls_dir: &Path,
    viewkey: &str,
    quality: &str,
    title: &str,
    on_log: Option<&LogCallback>,
    referer: &str,
    cookie_str: &str,
    proxy_url: Option<&str>,
    segment_concurrency: usize,
    request_timeout: f64,
    stop: &CancelFlag,
    prepare_write: &DiskReservationGuard,
    on_tick: Arc<dyn Fn(u64, u64, f64) + Send + Sync>,
    max_buffer_bytes: u64,
    site: Option<&str>,
    segment_semaphore: Option<&Arc<Semaphore>>,
    memory_budget: Option<&HlsMemoryBudget>,
    spill_to_disk: bool,
) -> HlsAioOutcome {
    let mut headers: Vec<(String, String)> = DOWNLOAD_HEADERS
        .iter()
        .map(|(name, value)| ((*name).to_owned(), (*value).to_owned()))
        .collect();
    headers.push(("Referer".to_owned(), referer.to_owned()));
    if !cookie_str.is_empty() {
        headers.push(("Cookie".to_owned(), cookie_str.to_owned()));
    }
    if let Err(error) = spawn_io({
        let hls_dir = hls_dir.to_path_buf();
        move || {
            remove_spilled_segments(&hls_dir);
            Ok(())
        }
    })
    .await
    {
        return HlsAioOutcome {
            error: error.to_string(),
            ..HlsAioOutcome::default()
        };
    }
    let _ = proxy_url;
    let req_timeout = request_timeout.max(1.0);
    let playlist_timeout = Duration::from_secs_f64(req_timeout);
    let seg_timeout = Duration::from_secs_f64(req_timeout);

    let fetch_m3u8 = |url: String| {
        let client = client.clone();
        let headers = headers.clone();
        let site = site.map(str::to_owned);
        async move {
            let media = media_http::open_media_response(
                &client,
                &url,
                &headers,
                site.as_deref(),
                playlist_timeout,
            )
            .await?;
            let status = media.response.status().as_u16();
            if status != 200 {
                return Ok::<(u16, String, String), MediaHttpError>((
                    status,
                    String::new(),
                    String::new(),
                ));
            }
            let mut body = Vec::new();
            let mut stream = media.response.bytes_stream();
            while let Some(chunk) = stream.next().await {
                let chunk = chunk
                    .map_err(|_| MediaHttpError::Request("playlist stream error".to_owned()))?;
                if body.len().saturating_add(chunk.len()) > MAX_PLAYLIST_BYTES {
                    return Ok((status, String::new(), String::new()));
                }
                body.extend_from_slice(&chunk);
            }
            Ok((
                status,
                String::from_utf8_lossy(&body).into_owned(),
                media.final_url,
            ))
        }
    };

    let mut active_playlist_url = playlist_url.to_owned();
    let mut playlist: Option<HlsMediaPlaylist> = None;
    let mut playlist_id = String::new();
    let mut media_playlist_resource = String::new();
    for hop in 0..2 {
        let request = fetch_m3u8(active_playlist_url.clone());
        let bounded = async {
            tokio::time::timeout(playlist_timeout, request)
                .await
                .map_err(|_| MediaHttpError::Request("HLS 清单读取超时".to_owned()))?
        };
        let result = match cancellable_future(stop, bounded).await {
            None => {
                return HlsAioOutcome {
                    cancelled: true,
                    ..HlsAioOutcome::default()
                };
            }
            Some(Ok(value)) => value,
            Some(Err(MediaHttpError::Policy(message))) => {
                return HlsAioOutcome {
                    error: format!("HLS 清单请求失败: {message}"),
                    non_retryable: true,
                    ..HlsAioOutcome::default()
                };
            }
            Some(Err(MediaHttpError::InvalidProxy(message))) => {
                return HlsAioOutcome {
                    error: format!("HLS 代理不受当前会话支持: {message}"),
                    non_retryable: true,
                    ..HlsAioOutcome::default()
                };
            }
            Some(Err(MediaHttpError::Request(message))) => {
                return HlsAioOutcome {
                    error: format!("HLS 清单请求失败: {message}"),
                    ..HlsAioOutcome::default()
                };
            }
        };
        let (status, m3u8_text, effective_url) = result;
        if matches!(status, 403 | 410 | 472) {
            return HlsAioOutcome {
                expired_code: Some(status),
                error: format!("HTTP {status}"),
                ..HlsAioOutcome::default()
            };
        }
        if status != 200 {
            return HlsAioOutcome {
                error: format!("HLS 清单拉取失败 (HTTP {status})"),
                playlist_fallback_needed: true,
                ..HlsAioOutcome::default()
            };
        }
        if effective_url.is_empty() {
            return HlsAioOutcome {
                error: "HLS 清单体积超出限制".to_owned(),
                playlist_fallback_needed: true,
                ..HlsAioOutcome::default()
            };
        }
        let parsed_result = if m3u8_text.len() >= 65_536 {
            let text = m3u8_text.clone();
            let url = effective_url.clone();
            spawn_io(move || Ok(parse_and_fingerprint_playlist(&text, &url)))
                .await
                .unwrap_or_else(|_| {
                    Err(HlsAioOutcome {
                        error: "非标准 HLS 媒体清单".to_owned(),
                        non_retryable: true,
                        playlist_fallback_needed: true,
                        ..HlsAioOutcome::default()
                    })
                })
        } else {
            parse_and_fingerprint_playlist(&m3u8_text, &effective_url)
        };
        drop(m3u8_text);
        let (parsed, id, variants) = match parsed_result {
            Ok(value) => value,
            Err(outcome) => return outcome,
        };
        if parsed.is_master {
            if hop > 0 {
                return HlsAioOutcome {
                    error: "不支持嵌套 HLS 主清单".to_owned(),
                    non_retryable: true,
                    ..HlsAioOutcome::default()
                };
            }
            let requested = normalized_quality(quality);
            let chosen = variants
                .iter()
                .find(|variant| requested.is_empty() || variant.height.to_string() == requested);
            let Some(chosen) = chosen else {
                return HlsAioOutcome {
                    error: "HLS 主清单没有请求的画质".to_owned(),
                    non_retryable: true,
                    ..HlsAioOutcome::default()
                };
            };
            if chosen.has_separate_audio() {
                return HlsAioOutcome {
                    error: "暂不支持音视频分离的 HLS 流".to_owned(),
                    non_retryable: true,
                    ..HlsAioOutcome::default()
                };
            }
            active_playlist_url = chosen.url.clone();
            continue;
        }
        playlist = Some(parsed);
        playlist_id = id;
        media_playlist_resource = playlist_resource(&effective_url);
        break;
    }
    let Some(playlist) = playlist else {
        return HlsAioOutcome {
            error: "HLS 主清单没有请求的画质".to_owned(),
            non_retryable: true,
            ..HlsAioOutcome::default()
        };
    };
    let total_segments = playlist.segment_urls.len();
    let norm_q = normalized_quality(quality);
    let stream_part = hls_dir.join("stream.part");
    let final_stream = hls_dir.join("stream.mp4");
    let mut completed_segments = 0usize;
    let mut stream_bytes = 0u64;
    let mut init_written = false;
    let mut reused = false;
    let old_meta = if hls_dir.exists() {
        let dir = hls_dir.to_path_buf();
        spawn_io(move || Ok(read_hls_manifest(&dir)))
            .await
            .unwrap_or(None)
    } else {
        None
    };
    if let Some(old) = old_meta.as_ref() {
        let same_playlist = old.get("engine").and_then(Value::as_str) == Some(AIOHTTP_ENGINE_NAME)
            && old.get("version").and_then(Value::as_i64) == Some(AIOHTTP_MANIFEST_VERSION)
            && old.get("viewkey").and_then(Value::as_str) == Some(viewkey)
            && old.get("quality").and_then(Value::as_str) == Some(norm_q.as_str())
            && old.get("segment_count").and_then(Value::as_i64) == Some(total_segments as i64)
            && old.get("playlist_id").and_then(Value::as_str) == Some(playlist_id.as_str())
            && old.get("playlist_resource").and_then(Value::as_str)
                == Some(media_playlist_resource.as_str())
            && old.get("media_sequence").and_then(Value::as_i64)
                == Some(playlist.media_sequence as i64)
            && old.get("discontinuity_sequence").and_then(Value::as_i64)
                == Some(playlist.discontinuity_sequence as i64)
            && old.get("key_resource").and_then(Value::as_str)
                == Some(playlist.key_resource.as_str())
            && old.get("is_fmp4").and_then(Value::as_bool).unwrap_or(false) == playlist.is_fmp4;
        if !same_playlist && let Some(callback) = on_log {
            callback(
                "INFO",
                &format!("{title}: 清单版本变化，放弃旧断点重新下载"),
            );
        }
        if same_playlist {
            let saved_completed = old
                .get("completed_segments")
                .map(parse_python_int)
                .unwrap_or(0);
            let saved_bytes = old.get("stream_bytes").map(parse_python_int).unwrap_or(0);
            let saved_init = old.get("init_written").map(parse_truthy).unwrap_or(false);
            let has_init_url = playlist.init_url.is_some();
            let final_stream_path = final_stream.clone();
            let stream_part_path = stream_part.clone();
            let reused_check = spawn_io(move || {
                let final_meta = std::fs::metadata(&final_stream_path);
                if saved_completed == total_segments as u64
                    && saved_bytes > 0
                    && final_meta
                        .as_ref()
                        .is_ok_and(|m| m.is_file() && m.len() == saved_bytes)
                {
                    return Ok((true, true, 0u64));
                }
                let actual_size = std::fs::metadata(&stream_part_path)
                    .map(|meta| meta.len())
                    .unwrap_or(u64::from(u32::MAX));
                if saved_completed <= total_segments as u64
                    && saved_bytes <= actual_size
                    && actual_size != u64::from(u32::MAX)
                    && (!has_init_url || saved_init || saved_completed == 0)
                {
                    return Ok((false, true, actual_size));
                }
                Ok((false, false, 0u64))
            })
            .await;
            if let Ok((already_done, can_reuse, _actual_size)) = reused_check {
                if already_done {
                    return HlsAioOutcome {
                        ok: true,
                        ..HlsAioOutcome::default()
                    };
                }
                if can_reuse {
                    completed_segments = saved_completed as usize;
                    stream_bytes = saved_bytes;
                    init_written = saved_init;
                    reused = true;
                }
            }
        }
    }
    if !reused {
        let dir = hls_dir.to_path_buf();
        if let Err(error) = spawn_io(move || recreate_hls_dir(&dir)).await {
            return HlsAioOutcome {
                error: error.to_string(),
                ..HlsAioOutcome::default()
            };
        }
        completed_segments = 0;
        stream_bytes = 0;
        init_written = false;
    }
    let has_durations = playlist.segment_durations.len() == total_segments
        && playlist.total_duration > 0.0
        && playlist
            .segment_durations
            .iter()
            .all(|duration| *duration > 0.0);
    let mut prefix_dur = vec![0.0f64; total_segments + 1];
    if has_durations {
        let mut running = 0.0f64;
        for (idx, duration) in playlist.segment_durations.iter().enumerate() {
            running += *duration;
            if let Some(slot) = prefix_dur.get_mut(idx + 1) {
                *slot = running;
            }
        }
    }
    let shared = Arc::new(Mutex::new(HlsShared {
        next_fetch_idx: completed_segments,
        ready_buffers: HashMap::new(),
        ready_buffered_bytes: 0,
        ready_buffered_duration: 0.0,
        in_flight_bytes: 0,
        stream_bytes,
        completed_segments,
        next_write_idx: completed_segments,
        abort: false,
        fatal_outcome: None,
        speed_window: VecDeque::new(),
        speed_window_bytes: 0,
        last_tick_at: 0.0,
        best_reported_bytes: stream_bytes,
        started: Instant::now(),
        init_bytes: 0,
        init_written,
    }));
    let notify = Arc::new(Notify::new());
    let manifest = Arc::new(HlsManifestInfo {
        hls_dir: hls_dir.to_path_buf(),
        viewkey: viewkey.to_owned(),
        quality: norm_q.clone(),
        total_segments,
        playlist_id: playlist_id.clone(),
        playlist_resource: media_playlist_resource,
        media_sequence: playlist.media_sequence,
        discontinuity_sequence: playlist.discontinuity_sequence,
        key_resource: playlist.key_resource.clone(),
        is_fmp4: playlist.is_fmp4,
        last_saved: tokio::sync::Mutex::new(None),
    });
    let meta = Arc::new(HlsProgressMeta {
        has_durations,
        prefix_dur,
        total_duration: playlist.total_duration,
        total_segments,
    });
    let _ = save_manifest(&manifest, &shared).await;
    let max_buffer_bytes = max_buffer_bytes.max(1);
    let budget = if spill_to_disk {
        Some(memory_budget.cloned().unwrap_or_else(|| {
            HlsMemoryBudget::new(
                max_buffer_bytes as usize,
                segment_concurrency.clamp(1, 16),
                1,
            )
        }))
    } else {
        None
    };
    let stream_file = {
        let path = stream_part.clone();
        spawn_io(move || {
            let mut options = OpenOptions::new();
            options.read(true).write(true).create(true);
            if !reused {
                options.truncate(true);
            }
            let mut file = options.open(&path)?;
            if reused {
                file.seek(SeekFrom::Start(stream_bytes))?;
                file.set_len(stream_bytes)?;
            }
            Ok(Arc::new(Mutex::new(file)))
        })
        .await
    };
    let stream_file = match stream_file {
        Ok(file) => file,
        Err(error) => {
            return HlsAioOutcome {
                error: error.to_string(),
                ..HlsAioOutcome::default()
            };
        }
    };
    if stream_bytes > 0 {
        record_speed_delta(&shared, &meta, 0, true, &on_tick);
    }
    if let Some(init_url) = playlist.init_url.clone()
        && !init_written
    {
        let headers_arc = Arc::new(headers.clone());
        let config = FetcherConfig {
            client: client.clone(),
            headers: headers_arc,
            site: site.map(str::to_owned),
            timeout: seg_timeout,
            hls_dir: hls_dir.to_path_buf(),
            segment_urls: Arc::new(playlist.segment_urls.clone()),
            total_segments,
            stop: stop.clone(),
            shared: shared.clone(),
            notify: notify.clone(),
            budget: budget.clone(),
            max_buffer_bytes,
            meta: meta.clone(),
            on_tick: on_tick.clone(),
            segment_semaphore: segment_semaphore.cloned(),
            guard: prepare_write.clone(),
            window_size: 1,
        };
        let init_result = fetch_segment_with_retries(&config, &init_url, completed_segments).await;
        match init_result {
            Err(disk_error) => {
                let _ = spawn_io({
                    let dir = hls_dir.to_path_buf();
                    move || {
                        remove_spilled_segments(&dir);
                        Ok(())
                    }
                })
                .await;
                return HlsAioOutcome {
                    error: disk_error.message.clone(),
                    disk_error: Some(disk_error),
                    ..HlsAioOutcome::default()
                };
            }
            Ok((None, code, err)) => {
                let _ = spawn_io({
                    let dir = hls_dir.to_path_buf();
                    move || {
                        remove_spilled_segments(&dir);
                        Ok(())
                    }
                })
                .await;
                if stop.is_cancelled() {
                    return HlsAioOutcome {
                        cancelled: true,
                        ..HlsAioOutcome::default()
                    };
                }
                return HlsAioOutcome {
                    expired_code: code,
                    error: if err.is_empty() {
                        "HLS 初始化分片下载失败".to_owned()
                    } else {
                        err
                    },
                    ..HlsAioOutcome::default()
                };
            }
            Ok((Some(segment), _, _)) => {
                if stop.is_cancelled() {
                    drop(segment);
                    let _ = spawn_io({
                        let dir = hls_dir.to_path_buf();
                        move || {
                            remove_spilled_segments(&dir);
                            Ok(())
                        }
                    })
                    .await;
                    return HlsAioOutcome {
                        cancelled: true,
                        ..HlsAioOutcome::default()
                    };
                }
                let init_size = segment.size as u64;
                let file = stream_file.clone();
                let guard = prepare_write.clone();
                let write_result = match tokio::task::spawn_blocking(move || {
                    write_hls_segments_blocking(&file, vec![segment], &guard, true)
                })
                .await
                {
                    Ok(result) => result,
                    Err(error) => Err(HlsWriteError::Io(std::io::Error::other(format!(
                        "init write task failed: {error}"
                    )))),
                };
                if let Err(error) = write_result {
                    let _ = spawn_io({
                        let dir = hls_dir.to_path_buf();
                        move || {
                            remove_spilled_segments(&dir);
                            Ok(())
                        }
                    })
                    .await;
                    return match error {
                        HlsWriteError::Disk(disk_error) => HlsAioOutcome {
                            error: disk_error.message.clone(),
                            disk_error: Some(disk_error),
                            ..HlsAioOutcome::default()
                        },
                        HlsWriteError::Io(io_error) => HlsAioOutcome {
                            error: io_error.to_string(),
                            ..HlsAioOutcome::default()
                        },
                    };
                }
                {
                    let mut state = shared
                        .lock()
                        .unwrap_or_else(|poisoned| poisoned.into_inner());
                    state.init_bytes = init_size;
                    state.in_flight_bytes = state.in_flight_bytes.saturating_sub(init_size);
                    state.stream_bytes = state.stream_bytes.saturating_add(init_size);
                    state.init_written = true;
                }
                let _ = save_manifest(&manifest, &shared).await;
            }
        }
    }
    let remaining_segments = total_segments - completed_segments;
    if remaining_segments > 0 {
        let workers = segment_concurrency
            .clamp(1, 16)
            .min(remaining_segments)
            .max(1);
        let window_size = if workers == 1 {
            1
        } else {
            (workers + 4).clamp(10, 20)
        };
        let segment_urls = Arc::new(playlist.segment_urls.clone());
        let headers_arc = Arc::new(headers.clone());
        let mut fetchers = tokio::task::JoinSet::new();
        for _ in 0..workers {
            let config = FetcherConfig {
                client: client.clone(),
                headers: headers_arc.clone(),
                site: site.map(str::to_owned),
                timeout: seg_timeout,
                hls_dir: hls_dir.to_path_buf(),
                segment_urls: segment_urls.clone(),
                total_segments,
                stop: stop.clone(),
                shared: shared.clone(),
                notify: notify.clone(),
                budget: budget.clone(),
                max_buffer_bytes,
                meta: meta.clone(),
                on_tick: on_tick.clone(),
                segment_semaphore: segment_semaphore.cloned(),
                guard: prepare_write.clone(),
                window_size,
            };
            fetchers.spawn(run_fetcher(config));
        }
        let writer_config = WriterConfig {
            file: stream_file.clone(),
            guard: prepare_write.clone(),
            manifest: manifest.clone(),
            shared: shared.clone(),
            notify: notify.clone(),
            stop: stop.clone(),
            meta: meta.clone(),
            total_segments,
            duration_of: playlist.segment_durations.clone(),
        };
        let writer_handle = tokio::spawn(run_writer(writer_config));
        let _ = writer_handle.await;
        if shared
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .abort
            || stop.is_cancelled()
        {
            shared
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .abort = true;
            notify.notify_waiters();
        }
        fetchers.abort_all();
        while fetchers.join_next().await.is_some() {}
        let file = stream_file.clone();
        let _ = tokio::task::spawn_blocking(move || {
            let mut guard = file.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
            guard.flush()
        })
        .await;
        let _ = save_manifest(&manifest, &shared).await;
        let (cancelled_now, fatal_outcome, completed_now) = {
            let final_state = shared
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            (
                stop.is_cancelled(),
                final_state.fatal_outcome.clone(),
                final_state.completed_segments,
            )
        };
        if cancelled_now {
            cleanup_ready_segments(&shared);
            let _ = spawn_io({
                let dir = hls_dir.to_path_buf();
                move || {
                    remove_spilled_segments(&dir);
                    Ok(())
                }
            })
            .await;
            return HlsAioOutcome {
                cancelled: true,
                ..HlsAioOutcome::default()
            };
        }
        if let Some(fatal) = fatal_outcome {
            cleanup_ready_segments(&shared);
            let _ = spawn_io({
                let dir = hls_dir.to_path_buf();
                move || {
                    remove_spilled_segments(&dir);
                    Ok(())
                }
            })
            .await;
            return fatal;
        }
        if completed_now < total_segments {
            cleanup_ready_segments(&shared);
            let _ = spawn_io({
                let dir = hls_dir.to_path_buf();
                move || {
                    remove_spilled_segments(&dir);
                    Ok(())
                }
            })
            .await;
            return HlsAioOutcome {
                error: "HLS 分片未能全部完成".to_owned(),
                ..HlsAioOutcome::default()
            };
        }
    } else {
        let file = stream_file.clone();
        let _ = tokio::task::spawn_blocking(move || {
            let mut guard = file.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
            guard.flush()
        })
        .await;
        let _ = save_manifest(&manifest, &shared).await;
    }
    cleanup_ready_segments(&shared);
    drop(stream_file);
    let _ = spawn_io({
        let dir = hls_dir.to_path_buf();
        move || {
            remove_spilled_segments(&dir);
            Ok(())
        }
    })
    .await;
    if stop.is_cancelled() {
        return HlsAioOutcome {
            cancelled: true,
            ..HlsAioOutcome::default()
        };
    }
    let part = stream_part.clone();
    let target = final_stream.clone();
    if let Err(error) = spawn_io(move || std::fs::rename(&part, &target)).await {
        return HlsAioOutcome {
            error: error.to_string(),
            ..HlsAioOutcome::default()
        };
    }
    record_speed_delta(&shared, &meta, 0, true, &on_tick);
    HlsAioOutcome {
        ok: true,
        ..HlsAioOutcome::default()
    }
}

fn cleanup_ready_segments(shared: &Arc<Mutex<HlsShared>>) {
    shared
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .ready_buffers
        .clear();
}

fn parse_python_int(value: &Value) -> u64 {
    match value {
        Value::Number(number) => number
            .as_u64()
            .or_else(|| number.as_i64().map(|v| v.max(0) as u64))
            .unwrap_or(0),
        Value::String(text) => text.trim().parse::<u64>().unwrap_or(0),
        Value::Bool(value) => u64::from(*value),
        _ => 0,
    }
}

fn parse_truthy(value: &Value) -> bool {
    match value {
        Value::Bool(value) => *value,
        Value::Number(number) => number.as_f64().is_some_and(|v| v != 0.0),
        Value::String(text) => !text.is_empty(),
        Value::Null => false,
        Value::Array(items) => !items.is_empty(),
        Value::Object(map) => !map.is_empty(),
    }
}

struct HlsProgressReporter {
    callback: Option<HlsProgressCallback>,
    last_dl: u64,
    last_total: u64,
    last_speed: f64,
    last_phase: String,
    closed: bool,
}

impl HlsProgressReporter {
    fn new(callback: Option<HlsProgressCallback>) -> Self {
        Self {
            callback,
            last_dl: 0,
            last_total: 0,
            last_speed: 0.0,
            last_phase: "downloading".to_owned(),
            closed: false,
        }
    }

    fn emit(&mut self, downloaded: u64, total: u64, speed: f64, phase: &str) {
        self.last_dl = downloaded;
        self.last_total = total;
        self.last_speed = if speed.is_finite() {
            speed.max(0.0)
        } else {
            0.0
        };
        self.last_phase = phase.to_owned();
        if let Some(callback) = self.callback.as_ref()
            && !self.closed
        {
            callback(downloaded, total, speed, phase);
        }
    }

    fn clog(&mut self, on_log: &Option<LogCallback>, level: &str, message: &str) {
        if let Some(callback) = on_log.as_ref() {
            callback(level, message);
        }
    }

    fn reset_retry_progress(&mut self) {
        if self.last_speed > 0.0 || self.last_phase != "downloading" {
            let dl = self.last_dl;
            let total = self.last_total;
            self.emit(dl, total, 0.0, "downloading");
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn hls_incomplete(
    hls_dir: &Path,
    error: String,
    cancelled: bool,
    disk_wait_bytes: u64,
    disk_wait: bool,
    retryable: bool,
    quality: &str,
    download_url: &str,
) -> DownloadOutcome {
    let dir = hls_dir.to_path_buf();
    let size = spawn_io(move || {
        let size = media_dir_size(&dir);
        if size == 0 && dir.is_dir() {
            let _ = std::fs::remove_dir_all(&dir);
        }
        Ok(size)
    })
    .await
    .unwrap_or(0);
    DownloadOutcome {
        success: false,
        cancelled,
        local_path: None,
        temp_path: (size > 0).then(|| hls_dir.to_path_buf()),
        file_size: size,
        quality: quality.to_owned(),
        download_url: download_url.to_owned(),
        error,
        disk_wait_bytes,
        disk_wait: disk_wait || disk_wait_bytes > 0,
        retryable,
    }
}

fn url_host_lowercase(raw_url: &str) -> Option<String> {
    url::Url::parse(raw_url)
        .ok()
        .and_then(|parsed| parsed.host_str().map(str::to_ascii_lowercase))
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum HlsRefreshOutcome {
    Updated,
    NotFound(String),
    Cancelled,
}

/// Quality filters to try when refreshing an HLS URL.
///
/// `preferred_qualities` is the user's explicit quality allowance (from the
/// target, job or settings). `current_quality` only describes the source in
/// use and is not treated as a lock: when the user has not restricted
/// qualities, a lower-quality fallback HLS may be used after the preferred
/// quality yields a non-HLS (for example MP4) URL. When the user restricted
/// qualities, we stay inside that set, so an explicit 720p lock cannot
/// silently downgrade to 480p.
fn hls_refresh_quality_stages(
    preferred_qualities: &Option<BTreeSet<String>>,
    current_quality: &str,
) -> Vec<Option<BTreeSet<String>>> {
    let current = normalized_quality(current_quality);
    let allowed = preferred_qualities
        .as_ref()
        .filter(|qualities| !qualities.is_empty());
    let mut stages = Vec::new();
    match allowed {
        Some(allowed) => {
            if !current.is_empty() && allowed.contains(&current) {
                let narrowed = BTreeSet::from([current]);
                if narrowed != *allowed {
                    stages.push(Some(narrowed));
                }
            }
            stages.push(Some(allowed.clone()));
        }
        None => {
            if !current.is_empty() {
                stages.push(Some(BTreeSet::from([current])));
            }
            stages.push(None);
        }
    }
    stages
}

#[allow(clippy::too_many_arguments)]
async fn refresh_playlist_url(
    parse_ctx: &Option<Arc<TaskHttpContext>>,
    selectors: &SelectorSettings,
    preferred_qualities: &Option<BTreeSet<String>>,
    xh_preferred_codec: &str,
    request_timeout: Option<f64>,
    page_url: &str,
    excluded_hls_urls: &BTreeSet<String>,
    excluded_hls_hosts: &BTreeSet<String>,
    require_different_url: bool,
    referer: &mut String,
    url: &mut String,
    current_quality: &mut String,
) -> HlsRefreshOutcome {
    let Some(parse_ctx) = parse_ctx.as_ref() else {
        return HlsRefreshOutcome::NotFound("缺少详情解析上下文".to_owned());
    };
    let target_page = if !page_url.is_empty() {
        page_url.to_owned()
    } else {
        referer.clone()
    };
    let stages = hls_refresh_quality_stages(preferred_qualities, current_quality);
    let mut last_reason = "未找到可用的 HLS 线路".to_owned();
    for stage in stages {
        if parse_ctx.is_cancelled() {
            return HlsRefreshOutcome::Cancelled;
        }
        let mut fetch_options = DetailFetchOptions::default()
            .xh_preferred_codec(xh_preferred_codec)
            .excluded_hls_urls(excluded_hls_urls.clone())
            .excluded_hls_hosts(excluded_hls_hosts.clone());
        if let Some(filters) = stage {
            fetch_options = fetch_options.preferred_qualities(filters);
        }
        if let Some(timeout) = request_timeout {
            fetch_options = fetch_options.timeout_secs(timeout);
        }
        let detail =
            fetch_single_video_detail(parse_ctx, &target_page, selectors, &fetch_options).await;
        if parse_ctx.is_cancelled() {
            return HlsRefreshOutcome::Cancelled;
        }
        let Some(detail_url) = detail
            .download_url
            .clone()
            .filter(|value| !value.trim().is_empty())
        else {
            last_reason = match detail
                .error
                .as_deref()
                .map(str::trim)
                .filter(|message| !message.is_empty())
            {
                Some(message) => format!("详情页未返回可用下载地址: {message}"),
                None => "详情页未返回可用下载地址".to_owned(),
            };
            continue;
        };
        let refreshed_fmt = detail.video_format.trim().to_lowercase();
        let accepted =
            (refreshed_fmt == "hls") || (refreshed_fmt.is_empty() && is_hls_url(&detail_url));
        if !accepted {
            let quality = detail.quality.trim();
            last_reason = if quality.is_empty() {
                "首选画质仅返回非 HLS 地址，当前 HLS 下载器无法处理".to_owned()
            } else {
                format!("首选画质 ({quality}) 仅返回非 HLS 地址，当前 HLS 下载器无法处理")
            };
            continue;
        }
        if require_different_url && detail_url == *url {
            last_reason = "备用 HLS 地址与当前地址相同".to_owned();
            continue;
        }
        *url = detail_url;
        if !detail.referer_url.is_empty() {
            *referer = detail.referer_url;
        }
        if !detail.quality.is_empty() {
            *current_quality = detail.quality;
        }
        return HlsRefreshOutcome::Updated;
    }
    HlsRefreshOutcome::NotFound(last_reason)
}

#[derive(Default)]
enum RemuxError {
    #[default]
    Cancelled,
    Disk(DiskSpaceError),
    Retry,
    NonRetryable(String),
    Io(String),
}

/// Download an HLS stream with fragment resume and lossless MP4 remuxing.
pub async fn download_hls_to_mp4(options: HlsDownloadOptions) -> DownloadOutcome {
    if !VIEWKEY_RE.is_match(&options.viewkey) {
        return DownloadOutcome::failure("缺少或无效的 viewkey");
    }
    let ffmpeg_bin = options
        .ffmpeg_bin
        .clone()
        .map(|value| value.trim().to_owned())
        .filter(|value| !value.is_empty())
        .or_else(|| find_in_path("ffmpeg"));
    let Some(ffmpeg_bin) = ffmpeg_bin else {
        return DownloadOutcome::failure(
            "未找到 ffmpeg 可执行文件，无法封装 HLS 视频（请安装 ffmpeg 或使用 Docker 部署）",
        );
    };
    let base_name = video_filename_base(&options.title, &options.viewkey);
    let default_hls_dir = options.temp_dir.join(format!("{base_name}.hls"));
    let hls_dir_result = {
        let default_dir = default_hls_dir.clone();
        let partial = options.partial_path.clone();
        let temp_dir = options.temp_dir.clone();
        spawn_io(move || {
            let mut hls_dir = default_dir;
            if let Some(partial) = partial.as_ref() {
                let metadata = std::fs::symlink_metadata(partial);
                let is_valid = metadata
                    .as_ref()
                    .is_ok_and(|meta| !meta.file_type().is_symlink() && meta.is_dir())
                    && partial
                        .file_name()
                        .map(|name| name.to_string_lossy().ends_with(".hls"))
                        .unwrap_or(false)
                    && is_within_directory(partial, &temp_dir);
                if is_valid {
                    hls_dir = partial.clone();
                }
            }
            let dir_meta = std::fs::symlink_metadata(&hls_dir);
            if dir_meta
                .as_ref()
                .is_ok_and(|meta| meta.file_type().is_symlink())
            {
                return Ok(Err("HLS 工作目录含不受信任的文件路径".to_owned()));
            }
            if dir_meta.as_ref().is_ok_and(|meta| meta.is_dir())
                && let Ok(entries) = std::fs::read_dir(&hls_dir)
            {
                for entry in entries.flatten() {
                    if entry
                        .file_type()
                        .map(|file_type| file_type.is_symlink())
                        .unwrap_or(false)
                    {
                        return Ok(Err("HLS 工作目录含不受信任的文件路径".to_owned()));
                    }
                }
            }
            Ok(Ok(hls_dir))
        })
        .await
    };
    let hls_dir = match hls_dir_result {
        Ok(Ok(dir)) => dir,
        Ok(Err(message)) => return DownloadOutcome::failure(message),
        Err(error) => return DownloadOutcome::failure(error.to_string()),
    };
    let mut url = options.playlist_url.trim().to_owned();
    let mut referer = if !options.referer_url.trim().is_empty() {
        options.referer_url.trim().to_owned()
    } else if !options.page_url.trim().is_empty() {
        options.page_url.trim().to_owned()
    } else {
        "https://xhamster.com/".to_owned()
    };
    let mut current_quality = options.quality.trim().to_owned();
    let site = options
        .parse_ctx
        .as_ref()
        .and_then(|ctx| ctx.site().map(str::to_owned));
    let disk = options
        .disk_budget
        .clone()
        .unwrap_or_else(|| DownloadDiskBudget::new(options.temp_dir.clone(), 0));
    let req_timeout = options.request_timeout.unwrap_or(30.0).max(1.0);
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
                error: format!("HLS 代理不受当前会话支持: {}", error.message()),
                retryable: false,
                ..DownloadOutcome::default()
            };
        }
    };
    let reporter = Arc::new(Mutex::new(HlsProgressReporter::new(
        options.on_progress.clone(),
    )));
    let attempts = options.max_attempts.max(1) as usize;
    let mut last_error = "HLS 下载失败".to_owned();
    let mut retried_corrupt_stream = false;
    if stop.is_cancelled() {
        return hls_incomplete(
            &hls_dir,
            "已取消".to_owned(),
            true,
            0,
            false,
            true,
            &current_quality,
            &url,
        )
        .await;
    }
    {
        let download_dir = options.download_dir.clone();
        let temp_dir = options.temp_dir.clone();
        if let Err(error) = spawn_io(move || {
            std::fs::create_dir_all(&download_dir)?;
            std::fs::create_dir_all(&temp_dir)?;
            Ok(())
        })
        .await
        {
            return hls_incomplete(
                &hls_dir,
                format!("文件读写失败: {error}"),
                false,
                0,
                false,
                true,
                &current_quality,
                &url,
            )
            .await;
        }
    }
    const MAX_PLAYLIST_FALLBACK_SWITCHES: usize = 3;
    let mut excluded_hls_urls: BTreeSet<String> = BTreeSet::new();
    let mut excluded_hls_hosts: BTreeSet<String> = BTreeSet::new();
    let mut fallback_switches = 0usize;
    let mut attempt = 0usize;
    while attempt < attempts {
        if stop.is_cancelled() {
            return hls_incomplete(
                &hls_dir,
                "已取消".to_owned(),
                true,
                0,
                false,
                true,
                &current_quality,
                &url,
            )
            .await;
        }
        let mut should_retry = false;
        let mut raw_stream: Option<PathBuf> = None;
        if url.is_empty() {
            let stop_flag = stop.clone();
            let refreshed = cancellable_future(
                &stop_flag,
                refresh_playlist_url(
                    &options.parse_ctx,
                    &options.selectors,
                    &options.preferred_qualities,
                    &options.xh_preferred_codec,
                    options.request_timeout,
                    &options.page_url,
                    &excluded_hls_urls,
                    &excluded_hls_hosts,
                    false,
                    &mut referer,
                    &mut url,
                    &mut current_quality,
                ),
            )
            .await;
            match refreshed {
                None | Some(HlsRefreshOutcome::Cancelled) => {
                    return hls_incomplete(
                        &hls_dir,
                        "已取消".to_owned(),
                        true,
                        0,
                        false,
                        true,
                        &current_quality,
                        &url,
                    )
                    .await;
                }
                Some(HlsRefreshOutcome::NotFound(reason)) => {
                    last_error = format!("无法解析 HLS 播放清单: {reason}");
                    should_retry = true;
                }
                Some(HlsRefreshOutcome::Updated) => {}
            }
        }
        if !should_retry {
            let prepare_write = match disk.reserve(0) {
                Ok(guard) => guard,
                Err(error) => {
                    return hls_incomplete(
                        &hls_dir,
                        error.message,
                        false,
                        error.required_bytes,
                        true,
                        true,
                        &current_quality,
                        &url,
                    )
                    .await;
                }
            };
            let tick = {
                let reporter = reporter.clone();
                Arc::new(move |downloaded: u64, total: u64, speed: f64| {
                    let mut guard = reporter
                        .lock()
                        .unwrap_or_else(|poisoned| poisoned.into_inner());
                    guard.emit(downloaded, total, speed, "downloading");
                }) as Arc<dyn Fn(u64, u64, f64) + Send + Sync>
            };
            let outcome = download_hls_aiohttp(
                client.clone(),
                &url,
                &hls_dir,
                &options.viewkey,
                &current_quality,
                &options.title,
                options.on_log.as_ref(),
                &referer,
                &options.cookie_str,
                options.proxy_url.as_deref(),
                options.segment_concurrency,
                req_timeout,
                &stop,
                &prepare_write,
                tick,
                options.max_buffer_bytes,
                site.as_deref(),
                options.segment_semaphore.as_ref(),
                options.memory_budget.as_ref(),
                options.spill_to_disk,
            )
            .await;
            if outcome.cancelled || stop.is_cancelled() {
                return hls_incomplete(
                    &hls_dir,
                    "已取消".to_owned(),
                    true,
                    0,
                    false,
                    true,
                    &current_quality,
                    &url,
                )
                .await;
            }
            if let Some(disk_error) = outcome.disk_error.clone() {
                return hls_incomplete(
                    &hls_dir,
                    disk_error.message,
                    false,
                    disk_error.required_bytes,
                    true,
                    true,
                    &current_quality,
                    &url,
                )
                .await;
            }
            if outcome.ok {
                let dir = hls_dir.clone();
                raw_stream = spawn_io(move || Ok(find_downloaded_stream(&dir, "stream")))
                    .await
                    .unwrap_or(None);
                if raw_stream.is_none() {
                    last_error = "HLS 下载完成后未找到视频流文件".to_owned();
                    should_retry = true;
                }
            } else {
                last_error = if outcome.error.is_empty() {
                    "HLS 分片下载失败".to_owned()
                } else {
                    outcome.error.clone()
                };
                if outcome.playlist_fallback_needed
                    && fallback_switches < MAX_PLAYLIST_FALLBACK_SWITCHES
                    && options.parse_ctx.is_some()
                {
                    if !url.is_empty() {
                        excluded_hls_urls.insert(url.clone());
                        if let Some(host) = url_host_lowercase(&url) {
                            excluded_hls_hosts.insert(host);
                        }
                    }
                    let stop_flag = stop.clone();
                    let refreshed = cancellable_future(
                        &stop_flag,
                        refresh_playlist_url(
                            &options.parse_ctx,
                            &options.selectors,
                            &options.preferred_qualities,
                            &options.xh_preferred_codec,
                            options.request_timeout,
                            &options.page_url,
                            &excluded_hls_urls,
                            &excluded_hls_hosts,
                            true,
                            &mut referer,
                            &mut url,
                            &mut current_quality,
                        ),
                    )
                    .await;
                    match refreshed {
                        None | Some(HlsRefreshOutcome::Cancelled) => {
                            return hls_incomplete(
                                &hls_dir,
                                "已取消".to_owned(),
                                true,
                                0,
                                false,
                                true,
                                &current_quality,
                                &url,
                            )
                            .await;
                        }
                        Some(HlsRefreshOutcome::Updated) => {
                            fallback_switches += 1;
                            if let Some(callback) = options.on_log.as_ref() {
                                callback(
                                    "INFO",
                                    &format!(
                                        "{}: HLS 播放清单异常（{last_error}），已切换备用线路重试",
                                        options.title
                                    ),
                                );
                            }
                            continue;
                        }
                        Some(HlsRefreshOutcome::NotFound(reason)) => {
                            last_error = format!("{last_error}；备用 HLS 线路切换失败: {reason}");
                        }
                    }
                }
                if outcome.non_retryable {
                    return hls_incomplete(
                        &hls_dir,
                        last_error,
                        false,
                        0,
                        false,
                        false,
                        &current_quality,
                        &url,
                    )
                    .await;
                }
                if outcome.expired_code.is_some() && attempt + 1 < attempts {
                    let code = outcome.expired_code.unwrap_or(0);
                    if let Some(callback) = options.on_log.as_ref() {
                        callback(
                            "INFO",
                            &format!(
                                "{}: HLS 签名链接疑似过期（HTTP {code}），重新解析链接并续传剩余分片",
                                options.title
                            ),
                        );
                    }
                    let stop_flag = stop.clone();
                    let refreshed = cancellable_future(
                        &stop_flag,
                        refresh_playlist_url(
                            &options.parse_ctx,
                            &options.selectors,
                            &options.preferred_qualities,
                            &options.xh_preferred_codec,
                            options.request_timeout,
                            &options.page_url,
                            &excluded_hls_urls,
                            &excluded_hls_hosts,
                            false,
                            &mut referer,
                            &mut url,
                            &mut current_quality,
                        ),
                    )
                    .await;
                    match refreshed {
                        None | Some(HlsRefreshOutcome::Cancelled) => {
                            return hls_incomplete(
                                &hls_dir,
                                "已取消".to_owned(),
                                true,
                                0,
                                false,
                                true,
                                &current_quality,
                                &url,
                            )
                            .await;
                        }
                        Some(HlsRefreshOutcome::Updated) => {}
                        Some(HlsRefreshOutcome::NotFound(reason)) => {
                            last_error = format!("{last_error}；HLS 链接刷新失败: {reason}");
                        }
                    }
                }
                should_retry = true;
            }
        }
        if !should_retry && let Some(raw) = raw_stream.clone() {
            if stop.is_cancelled() {
                return hls_incomplete(
                    &hls_dir,
                    "已取消".to_owned(),
                    true,
                    0,
                    false,
                    true,
                    &current_quality,
                    &url,
                )
                .await;
            }
            let raw_for_size = raw.clone();
            let raw_size =
                match spawn_io(move || std::fs::metadata(&raw_for_size).map(|meta| meta.len()))
                    .await
                {
                    Ok(size) => size,
                    Err(error) => {
                        return hls_incomplete(
                            &hls_dir,
                            format!("文件读写失败: {error}"),
                            false,
                            0,
                            false,
                            true,
                            &current_quality,
                            &url,
                        )
                        .await;
                    }
                };
            {
                let mut guard = reporter
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                guard.emit(0, raw_size, 0.0, "remuxing");
            }
            let remux_permit = if let Some(sem) = options.remux_semaphore.as_ref() {
                match cancellable_future(&stop, sem.clone().acquire_owned()).await {
                    Some(Ok(permit)) => Some(permit),
                    Some(Err(_)) | None => {
                        return hls_incomplete(
                            &hls_dir,
                            "已取消".to_owned(),
                            true,
                            0,
                            false,
                            true,
                            &current_quality,
                            &url,
                        )
                        .await;
                    }
                }
            } else {
                None
            };
            if stop.is_cancelled() {
                drop(remux_permit);
                return hls_incomplete(
                    &hls_dir,
                    "已取消".to_owned(),
                    true,
                    0,
                    false,
                    true,
                    &current_quality,
                    &url,
                )
                .await;
            }
            let remuxed_mp4 = hls_dir.join("remuxed.mp4");
            {
                let path = remuxed_mp4.clone();
                let _ = spawn_io(move || {
                    let _ = std::fs::remove_file(&path);
                    Ok(())
                })
                .await;
            }
            let remux_result: Result<(PathBuf, u64), RemuxError> = async {
                let _reservation = disk.reserve(raw_size).map_err(RemuxError::Disk)?;
                let raw_for_ts = raw.clone();
                let is_ts = spawn_io(move || Ok(looks_like_ts(&raw_for_ts)))
                    .await
                    .map_err(|error| RemuxError::Io(error.to_string()))?;
                let reporter_for_remux = reporter.clone();
                let (ok_remux, remux_err) = remux_stream_to_mp4(
                    &ffmpeg_bin,
                    &raw,
                    &remuxed_mp4,
                    is_ts,
                    raw_size,
                    &stop,
                    move |written, total, speed| {
                        let mut guard = reporter_for_remux
                            .lock()
                            .unwrap_or_else(|poisoned| poisoned.into_inner());
                        guard.emit(written, total, speed, "remuxing");
                    },
                )
                .await;
                if stop.is_cancelled() {
                    return Err(RemuxError::Cancelled);
                }
                if !ok_remux {
                    last_error = format!("HLS 封装失败: {remux_err}");
                    if corrupt_input(&remux_err) {
                        if retried_corrupt_stream {
                            let raw_path = raw.clone();
                            let manifest_path = hls_dir.join("manifest.json");
                            let tmp_manifest = hls_dir.join("manifest.json.tmp");
                            let _ = spawn_io(move || {
                                let _ = std::fs::remove_file(&raw_path);
                                let _ = std::fs::remove_file(&manifest_path);
                                let _ = std::fs::remove_file(&tmp_manifest);
                                Ok(())
                            })
                            .await;
                            return Err(RemuxError::NonRetryable(last_error.clone()));
                        }
                        let bad = hls_dir.join(BAD_STREAM);
                        let raw_path = raw.clone();
                        let bad_path = bad.clone();
                        let _ = spawn_io(move || std::fs::rename(&raw_path, &bad_path)).await;
                        retried_corrupt_stream = true;
                        if let Some(callback) = options.on_log.as_ref() {
                            callback(
                                "WARNING",
                                &format!("{}: 已隔离损坏的 HLS 输入流", options.title),
                            );
                        }
                    }
                    return Err(RemuxError::Retry);
                }
                let final_size = {
                    let path = remuxed_mp4.clone();
                    spawn_io(move || {
                        Ok(std::fs::metadata(&path).map(|meta| meta.len()).unwrap_or(0))
                    })
                    .await
                    .map_err(|error| RemuxError::Io(error.to_string()))?
                };
                let remuxed_path = remuxed_mp4.clone();
                let min_size = options.min_file_size_bytes;
                let valid = spawn_io(move || {
                    Ok(is_valid_video_file(
                        &remuxed_path,
                        min_size,
                        Some(final_size),
                    ))
                })
                .await
                .map_err(|error| RemuxError::Io(error.to_string()))?;
                if !valid {
                    last_error = "封装后的 MP4 未通过完整性校验".to_owned();
                    return Err(RemuxError::Retry);
                }
                if stop.is_cancelled() {
                    return Err(RemuxError::Cancelled);
                }
                let download_dir = options.download_dir.clone();
                let base_name = base_name.clone();
                let quality = current_quality.clone();
                let replace_existing = options.replace_existing;
                let remuxed_for_move = remuxed_mp4.clone();
                let final_path = spawn_io(move || {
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
                            final_path = download_dir.join(format!("{stem}.{suffix}.mp4"));
                            suffix = suffix.saturating_add(1);
                            if suffix == u64::MAX {
                                break;
                            }
                        }
                    }
                    std::fs::rename(&remuxed_for_move, &final_path)?;
                    Ok(final_path)
                })
                .await
                .map_err(|error| RemuxError::Io(error.to_string()))?;
                Ok((final_path, final_size))
            }
            .await;
            {
                let path = remuxed_mp4.clone();
                let _ = spawn_io(move || {
                    let _ = std::fs::remove_file(&path);
                    Ok(())
                })
                .await;
            }
            match remux_result {
                Ok((final_path, final_size)) => {
                    let dir = hls_dir.clone();
                    let _ = spawn_io(move || {
                        let _ = std::fs::remove_dir_all(&dir);
                        Ok(())
                    })
                    .await;
                    drop(remux_permit);
                    if let Some(callback) = options.on_log.as_ref() {
                        callback("INFO", "HLS 下载完成");
                    }
                    return DownloadOutcome {
                        success: true,
                        local_path: Some(final_path),
                        file_size: final_size,
                        quality: current_quality,
                        download_url: url,
                        ..DownloadOutcome::default()
                    };
                }
                Err(RemuxError::Disk(error)) => {
                    drop(remux_permit);
                    return hls_incomplete(
                        &hls_dir,
                        error.message,
                        false,
                        error.required_bytes,
                        true,
                        true,
                        &current_quality,
                        &url,
                    )
                    .await;
                }
                Err(RemuxError::Cancelled) => {
                    drop(remux_permit);
                    return hls_incomplete(
                        &hls_dir,
                        "已取消".to_owned(),
                        true,
                        0,
                        false,
                        true,
                        &current_quality,
                        &url,
                    )
                    .await;
                }
                Err(RemuxError::NonRetryable(message)) => {
                    drop(remux_permit);
                    return hls_incomplete(
                        &hls_dir,
                        message,
                        false,
                        0,
                        false,
                        false,
                        &current_quality,
                        &url,
                    )
                    .await;
                }
                Err(RemuxError::Io(message)) => {
                    drop(remux_permit);
                    return hls_incomplete(
                        &hls_dir,
                        format!("文件读写失败: {message}"),
                        false,
                        0,
                        false,
                        true,
                        &current_quality,
                        &url,
                    )
                    .await;
                }
                Err(RemuxError::Retry) => {
                    drop(remux_permit);
                    should_retry = true;
                }
            }
        }
        if should_retry && attempt + 1 < attempts {
            {
                let mut guard = reporter
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                guard.reset_retry_progress();
                guard.clog(
                    &options.on_log,
                    "WARNING",
                    &format!("{}: {last_error}，准备重试", options.title),
                );
            }
            let delay =
                (options.retry_delay_base * 2f64.powi(attempt as i32)).min(options.retry_delay_max);
            if !cancellable_sleep(&stop, delay).await {
                return hls_incomplete(
                    &hls_dir,
                    "已取消".to_owned(),
                    true,
                    0,
                    false,
                    true,
                    &current_quality,
                    &url,
                )
                .await;
            }
        }
        attempt += 1;
    }
    {
        let mut guard = reporter
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        guard.closed = true;
    }
    hls_incomplete(
        &hls_dir,
        last_error,
        false,
        0,
        false,
        true,
        &current_quality,
        &url,
    )
    .await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_playlist_flags_and_fingerprint_ignore_signatures() {
        let body = "#EXTM3U\n#EXT-X-MAP:URI=\"init.mp4?token=a\"\n#EXTINF:4,\nseg.m4s?token=a\n#EXT-X-ENDLIST\n";
        let parsed = parse_hls_media_playlist(body, "https://cdn.example/index.m3u8");
        assert!(parsed.is_fmp4 && parsed.is_endlist);
        assert_eq!(parsed.segment_durations, vec![4.0]);
        assert_eq!(
            playlist_resource("https://cdn.example/seg.m4s?token=a&track=1"),
            "/seg.m4s?track=1"
        );
        let body2 = body.replace("token=a", "token=b");
        let parsed2 = parse_hls_media_playlist(&body2, "https://cdn.example/index.m3u8");
        assert_eq!(
            playlist_fingerprint(&parsed, "/index.m3u8"),
            playlist_fingerprint(&parsed2, "/index.m3u8")
        );
        let mut versioned = parse_hls_media_playlist(
            "#EXTM3U\n#EXT-X-MEDIA-SEQUENCE:100\n#EXTINF:4,\nseg.m4s\n#EXT-X-ENDLIST\n",
            "https://cdn.example/index.m3u8",
        );
        assert_eq!(versioned.media_sequence, 100);
        assert_ne!(
            playlist_fingerprint(&versioned, "/index.m3u8"),
            playlist_fingerprint(&parsed, "/index.m3u8")
        );
        versioned.media_sequence = 0;
        versioned.discontinuity_sequence = 7;
        assert_ne!(
            playlist_fingerprint(&versioned, "/index.m3u8"),
            playlist_fingerprint(&parsed, "/index.m3u8")
        );
    }

    #[test]
    fn classify_media_playlist_distinguishes_on_demand_live_and_truncated() {
        let base = "https://cdn.example/index.m3u8";
        let complete = "#EXTM3U\n#EXT-X-PLAYLIST-TYPE:VOD\n#EXTINF:4,\nseg.ts\n#EXT-X-ENDLIST\n";
        assert_eq!(
            classify_hls_media_playlist(complete, base),
            HlsMediaPlaylistClass::Complete
        );
        let event_complete =
            "#EXTM3U\n#EXT-X-PLAYLIST-TYPE:EVENT\n#EXTINF:4,\nseg.ts\n#EXT-X-ENDLIST\n";
        assert_eq!(
            classify_hls_media_playlist(event_complete, base),
            HlsMediaPlaylistClass::Complete
        );
        let truncated = "#EXTM3U\n#EXT-X-PLAYLIST-TYPE:VOD\n#EXTINF:4,\nseg.ts\n";
        assert_eq!(
            classify_hls_media_playlist(truncated, base),
            HlsMediaPlaylistClass::TruncatedVod
        );
        let event_truncated = "#EXTM3U\n#EXT-X-PLAYLIST-TYPE:EVENT\n#EXTINF:4,\nseg.ts\n";
        assert_eq!(
            classify_hls_media_playlist(event_truncated, base),
            HlsMediaPlaylistClass::TruncatedVod
        );
        let live = "#EXTM3U\n#EXTINF:4,\nseg.ts\n";
        assert_eq!(
            classify_hls_media_playlist(live, base),
            HlsMediaPlaylistClass::Live
        );
        let master = "#EXTM3U\n#EXT-X-STREAM-INF:BANDWIDTH=1,RESOLUTION=1280x720\n720p.m3u8\n";
        assert_eq!(
            classify_hls_media_playlist(master, base),
            HlsMediaPlaylistClass::Unsupported
        );
        assert_eq!(
            classify_hls_media_playlist("720p.h264.mp4<html>broken", base),
            HlsMediaPlaylistClass::Unsupported
        );
        let parsed = parse_hls_media_playlist(truncated, base);
        assert_eq!(parsed.playlist_type, "VOD");
        assert!(!parsed.is_endlist && parsed.declares_on_demand());
    }

    #[test]
    fn refresh_quality_stages_only_relax_without_an_explicit_quality_lock() {
        let locked_720 = Some(BTreeSet::from(["720".to_owned()]));
        let allowed_1080_720 = Some(BTreeSet::from(["1080".to_owned(), "720".to_owned()]));
        let allowed_720_480 = Some(BTreeSet::from(["720".to_owned(), "480".to_owned()]));
        assert_eq!(
            hls_refresh_quality_stages(&None, "720p"),
            vec![Some(BTreeSet::from(["720".to_owned()])), None,]
        );
        assert_eq!(
            hls_refresh_quality_stages(&locked_720, "720p"),
            vec![Some(BTreeSet::from(["720".to_owned()]))]
        );
        assert_eq!(
            hls_refresh_quality_stages(&locked_720, ""),
            vec![Some(BTreeSet::from(["720".to_owned()]))]
        );
        assert_eq!(
            hls_refresh_quality_stages(&allowed_1080_720, "1080p"),
            vec![
                Some(BTreeSet::from(["1080".to_owned()])),
                allowed_1080_720.clone(),
            ]
        );
        assert_eq!(
            hls_refresh_quality_stages(&allowed_720_480, "720p"),
            vec![
                Some(BTreeSet::from(["720".to_owned()])),
                allowed_720_480.clone(),
            ]
        );
    }

    #[test]
    fn memory_budget_reserves_and_releases() {
        let budget = HlsMemoryBudget::new(1024 * 1024, 1, 1);
        assert!(!budget.try_reserve(budget.payload_limit() + 1));
        assert!(budget.try_reserve(100));
        assert_eq!(budget.used_bytes(), 100);
        budget.release(100);
        assert_eq!(budget.used_bytes(), 0);
    }

    #[test]
    fn hls_progress_estimate_never_spikes_to_99_percent_on_tiny_early_segment() {
        let total_segments = 100usize;
        let prefix_dur: Vec<f64> = (0..=total_segments).map(|i| (i as f64) * 4.0).collect();
        let meta = HlsProgressMeta {
            has_durations: true,
            prefix_dur,
            total_duration: 400.0,
            total_segments,
        };
        let shared = Arc::new(Mutex::new(HlsShared {
            next_fetch_idx: 12,
            ready_buffers: HashMap::new(),
            ready_buffered_bytes: 0,
            ready_buffered_duration: 0.0,
            in_flight_bytes: 15 * 1024 * 1024,
            stream_bytes: 50 * 1024,
            completed_segments: 1,
            next_write_idx: 1,
            abort: false,
            fatal_outcome: None,
            speed_window: VecDeque::new(),
            speed_window_bytes: 0,
            last_tick_at: 0.0,
            best_reported_bytes: 0,
            started: Instant::now(),
            init_bytes: 0,
            init_written: false,
        }));
        let recorded = Arc::new(Mutex::new(Vec::<(u64, u64)>::new()));
        let recorded_c = recorded.clone();
        let on_tick = Arc::new(move |dl: u64, total: u64, _speed: f64| {
            recorded_c.lock().unwrap().push((dl, total));
        }) as Arc<dyn Fn(u64, u64, f64) + Send + Sync>;

        record_speed_delta(&shared, &meta, 1024, true, &on_tick);
        let samples = recorded.lock().unwrap();
        assert_eq!(samples.len(), 1);
        let (dl, est_total) = samples[0];
        let ratio = dl as f64 / est_total as f64;
        assert!(
            ratio <= 0.13,
            "early HLS estimate spiked ratio to {ratio:.4} (dl={dl}, est_total={est_total})"
        );
    }
}
