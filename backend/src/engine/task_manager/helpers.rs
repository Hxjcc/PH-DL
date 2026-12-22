//! Pure helper utilities, checkpoint inspection, and temp-file management for
//! `TaskManager`.
//!
//! Semantic port of the helper and temp-file sections of
//! `backend/app/engine/task_manager.py`.

use std::collections::{BTreeSet, HashMap, HashSet};
use std::path::{Path, PathBuf};

use serde_json::{Map, Value};

use crate::config::RuntimeSettings;
use crate::db::repo::normalize_site;
use crate::parsers::pornhub::video::extract_viewkey_from_url;
use crate::parsers::xhamster::url::{is_xhamster_short_url, is_xhamster_url};
use crate::services::downloader::{read_download_checkpoint, remove_download_checkpoint};
use crate::services::filename::{
    is_valid_video_file, is_within_directory, normalized_quality, sanitize_filename,
};
use crate::services::hls::{media_dir_size, read_hls_manifest};

/// Pending detail-fetch specification fed into the streaming download pipeline.
#[derive(Debug, Clone)]
pub struct PendingParseSpec {
    pub item_id: i64,
    pub page_url: String,
    pub page_num: i64,
    pub item_num: i64,
    pub default_uploader: String,
    pub default_type: String,
    pub group_by_uploader: bool,
    pub uploader_hint: Option<(String, String)>,
    pub site: String,
}

/// Residual temp artifact summary matching `GET /api/jobs/temp-files`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TempFileEntry {
    pub site: String,
    pub name: String,
    pub folder: String,
    pub viewkey: String,
    pub size_bytes: u64,
    pub path: String,
    pub quality: String,
    pub verified_checkpoint: bool,
}

impl TempFileEntry {
    pub fn to_json(&self) -> Value {
        serde_json::json!({
            "site": self.site,
            "name": self.name,
            "folder": self.folder,
            "viewkey": self.viewkey,
            "size_bytes": self.size_bytes,
            "path": self.path,
            "quality": self.quality,
            "verified_checkpoint": self.verified_checkpoint,
        })
    }
}

pub fn split_csv_set(raw: Option<&str>, lower: bool) -> Option<BTreeSet<String>> {
    let raw = raw?.trim();
    if raw.is_empty() {
        return None;
    }
    let normalized = raw.replace('，', ",");
    let mut result = BTreeSet::new();
    for part in normalized.split(',') {
        let trimmed = part.trim();
        if trimmed.is_empty() {
            continue;
        }
        if lower {
            result.insert(trimmed.to_lowercase());
        } else {
            result.insert(trimmed.to_owned());
        }
    }
    if result.is_empty() {
        None
    } else {
        Some(result)
    }
}

pub fn quality_set(raw: Option<&str>) -> Option<BTreeSet<String>> {
    let parts = split_csv_set(raw, false)?;
    let mut set = BTreeSet::new();
    for part in parts {
        let norm = normalized_quality(&part);
        if !norm.is_empty() {
            set.insert(norm);
        }
    }
    if set.is_empty() { None } else { Some(set) }
}

pub fn quality_height(quality: &str) -> i64 {
    let norm = normalized_quality(quality);
    if !norm.is_empty() && norm.bytes().all(|b| b.is_ascii_digit()) {
        norm.parse::<i64>().unwrap_or(0)
    } else {
        0
    }
}

pub fn ledger_quality_satisfies_request(
    ledger: Option<&Map<String, Value>>,
    requested: Option<&BTreeSet<String>>,
    item_quality: &str,
) -> bool {
    let Some(ledger) = ledger else {
        return false;
    };
    let Some(requested) = requested else {
        return true;
    };
    if requested.is_empty() {
        return true;
    }
    let saved_raw = ledger.get("quality").and_then(Value::as_str).unwrap_or("");
    let saved = normalized_quality(saved_raw);
    if saved.is_empty() {
        return false;
    }
    let norm_item = normalized_quality(item_quality);
    if !norm_item.is_empty() {
        return saved == norm_item;
    }
    if !requested.contains(&saved) {
        return false;
    }
    let saved_h = quality_height(&saved);
    let max_req_h = requested
        .iter()
        .map(|q| quality_height(q))
        .max()
        .unwrap_or(0);
    requested.len() == 1 || (saved_h > 0 && saved_h >= max_req_h)
}

pub fn uploaded_ledger_satisfies_request(
    ledger: Option<&Map<String, Value>>,
    requested: Option<&BTreeSet<String>>,
    item_quality: &str,
) -> bool {
    ledger.is_some_and(|row| {
        row.get("status").and_then(Value::as_str) == Some("uploaded")
            && ledger_quality_satisfies_request(Some(row), requested, item_quality)
    })
}

pub fn effective_auto_upload(params: &Map<String, Value>, settings: &RuntimeSettings) -> bool {
    match params.get("auto_upload") {
        Some(Value::Bool(true)) => true,
        Some(Value::Bool(false)) => false,
        None | Some(Value::Null) => settings.uploader_enabled,
        Some(_) => false,
    }
}

pub fn item_site(item: &Map<String, Value>) -> String {
    let page_url = item.get("page_url").and_then(Value::as_str);
    if is_xhamster_url(page_url) {
        "xhamster".to_owned()
    } else {
        normalize_site(
            item.get("site")
                .and_then(Value::as_str)
                .unwrap_or("pornhub"),
        )
    }
}

pub fn item_key(viewkey: &str, page_url: &str) -> String {
    if !viewkey.is_empty() {
        return viewkey.to_owned();
    }
    extract_viewkey_from_url(Some(page_url)).unwrap_or_else(|| page_url.to_owned())
}

pub fn target_folder_name(
    username: Option<&str>,
    target_type: &str,
    site: &str,
    page_url: Option<&str>,
) -> String {
    let t = if target_type.trim().is_empty() {
        "model".to_owned()
    } else {
        target_type.trim().to_lowercase()
    };
    let s = normalize_site(site);
    let base = if t == "liked" {
        "My_Liked_Videos".to_owned()
    } else if s == "xhamster" && t == "favorites" {
        "My_Favorites".to_owned()
    } else {
        let raw_name = username
            .map(str::trim)
            .filter(|name| !name.is_empty())
            .unwrap_or("Ungrouped");
        let clean = sanitize_filename(raw_name, 200);
        if t == "favorites" {
            format!("{clean}_favorites")
        } else {
            clean
        }
    };
    if s == "xhamster" && is_xhamster_short_url(page_url) {
        format!("{base}/shorts")
    } else {
        base
    }
}

pub fn resolve_download_and_temp_dirs(
    downloads_root: &Path,
    temp_root: &Path,
    uploader_folder: &str,
    site: &str,
) -> (PathBuf, PathBuf) {
    let site_norm = normalize_site(site);
    let mut dl = if site_norm == "xhamster" {
        downloads_root.join("xHamster")
    } else {
        downloads_root.to_path_buf()
    };
    let mut tmp = if site_norm == "xhamster" {
        temp_root.join("xHamster")
    } else {
        temp_root.to_path_buf()
    };
    for part in uploader_folder.split('/') {
        let trimmed = part.trim();
        if trimmed.is_empty() || trimmed == "." || trimmed == ".." {
            continue;
        }
        let clean = sanitize_filename(trimmed, 180);
        dl = dl.join(&clean);
        tmp = tmp.join(&clean);
    }
    (dl, tmp)
}

pub fn extract_viewkey_from_artifact_name(name: &str, stem: &str) -> String {
    if let Some(vk) = extract_viewkey_from_url(Some(name)) {
        return vk;
    }
    if let Some((_, rest)) = stem.rsplit_once('[')
        && let Some((inside, _)) = rest.split_once(']')
    {
        return inside.to_owned();
    }
    String::new()
}

pub fn infer_temp_site(temp_root: &Path, path: &Path) -> String {
    if let (Ok(resolved), Ok(root)) = (path.canonicalize(), temp_root.canonicalize())
        && let Ok(rel) = resolved.strip_prefix(&root)
        && let Some(first) = rel.components().next()
        && first
            .as_os_str()
            .to_string_lossy()
            .eq_ignore_ascii_case("xhamster")
    {
        return "xhamster".to_owned();
    }
    "pornhub".to_owned()
}

pub fn infer_temp_folder(temp_root: &Path, path: &Path) -> String {
    if let (Ok(resolved), Ok(root)) = (path.canonicalize(), temp_root.canonicalize())
        && let Ok(rel) = resolved.strip_prefix(&root)
    {
        let mut parts: Vec<String> = rel
            .components()
            .map(|c| c.as_os_str().to_string_lossy().into_owned())
            .collect();
        if !parts.is_empty() {
            parts.pop();
        }
        if parts
            .first()
            .is_some_and(|first| first.eq_ignore_ascii_case("xhamster"))
        {
            parts.remove(0);
        }
        if !parts.is_empty() {
            return parts.join("/");
        }
    }
    path.parent()
        .and_then(|parent| parent.file_name())
        .map(|name| name.to_string_lossy().into_owned())
        .unwrap_or_default()
}

/// Scan `temp_root` for `*.mp4.tmp` files and `*.hls` directories without
/// descending into `*.hls` segment folders.
pub fn iter_temp_artifacts(temp_root: &Path) -> (Vec<PathBuf>, Vec<PathBuf>) {
    let mut mp4_tmps = Vec::new();
    let mut hls_dirs = Vec::new();
    if !temp_root.exists() {
        return (mp4_tmps, hls_dirs);
    }
    let mut stack: Vec<(PathBuf, usize)> = vec![(temp_root.to_path_buf(), 0)];
    let max_depth = 4;
    while let Some((current, depth)) = stack.pop() {
        let Ok(entries) = std::fs::read_dir(&current) else {
            continue;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            let Ok(meta) = std::fs::symlink_metadata(&path) else {
                continue;
            };
            if meta.file_type().is_symlink() {
                continue;
            }
            let name = entry.file_name().to_string_lossy().into_owned();
            if meta.is_dir() {
                if name.ends_with(".hls") {
                    hls_dirs.push(path);
                } else if depth < max_depth {
                    stack.push((path, depth + 1));
                }
            } else if name.ends_with(".mp4.tmp") && meta.is_file() {
                mp4_tmps.push(path);
            }
        }
    }
    mp4_tmps.sort();
    hls_dirs.sort();
    (mp4_tmps, hls_dirs)
}

pub fn hls_dir_has_segments(hls_dir: &Path) -> bool {
    let Ok(entries) = std::fs::read_dir(hls_dir) else {
        return false;
    };
    for entry in entries.flatten() {
        let name = entry.file_name().to_string_lossy().into_owned();
        if (name.starts_with("seg_") && name.ends_with(".tmp"))
            || matches!(
                name.as_str(),
                "manifest.json" | "manifest.json.tmp" | "invalid-stream.mp4"
            )
            || name.ends_with(".ytdl")
        {
            continue;
        }
        let path = entry.path();
        let Ok(meta) = std::fs::symlink_metadata(&path) else {
            continue;
        };
        if !meta.file_type().is_symlink() && meta.is_file() && meta.len() > 0 {
            return true;
        }
    }
    false
}

pub fn existing_temp_size(temp_path: &str, temp_root: &Path) -> u64 {
    let raw = temp_path.trim();
    if raw.is_empty() {
        return 0;
    }
    let path = PathBuf::from(raw);
    let Ok(meta) = std::fs::symlink_metadata(&path) else {
        return 0;
    };
    if meta.file_type().is_symlink() || !is_within_directory(&path, temp_root) {
        return 0;
    }
    if meta.is_file() {
        return meta.len();
    }
    if meta.is_dir() && raw.ends_with(".hls") {
        return media_dir_size(&path);
    }
    0
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LocalFileError {
    Missing,
    Inaccessible,
    SizeMismatch,
    TooSmall,
    Invalid,
}

pub fn expected_file_size(
    item: Option<&Map<String, Value>>,
    ledger: Option<&Map<String, Value>>,
) -> Option<u64> {
    item.map(|row| json_i64(row, "bytes_total"))
        .filter(|n| *n > 0)
        .or_else(|| {
            ledger
                .map(|row| json_i64(row, "file_size"))
                .filter(|n| *n > 0)
        })
        .map(|n| n as u64)
}

pub fn existing_local_file(
    local_path: &str,
    downloads_root: &Path,
    min_size_bytes: u64,
    expected_size: Option<u64>,
) -> Result<(PathBuf, u64), LocalFileError> {
    let path = PathBuf::from(local_path.trim());
    if path.as_os_str().is_empty() {
        return Err(LocalFileError::Inaccessible);
    }
    let meta = std::fs::symlink_metadata(&path).map_err(|err| {
        if err.kind() == std::io::ErrorKind::NotFound
            && path.starts_with(downloads_root)
            && downloads_root.is_dir()
        {
            LocalFileError::Missing
        } else {
            LocalFileError::Inaccessible
        }
    })?;
    if !meta.is_file() || !is_within_directory(&path, downloads_root) {
        return Err(LocalFileError::Inaccessible);
    }
    let size = meta.len();
    if expected_size.is_some_and(|expected| size != expected) {
        return Err(LocalFileError::SizeMismatch);
    }
    if size < min_size_bytes.max(1) {
        return Err(LocalFileError::TooSmall);
    }
    let before =
        crate::services::file_ops::file_snapshot(&path).ok_or(LocalFileError::Inaccessible)?;
    if before.st_size != size || !is_valid_video_file(&path, min_size_bytes, expected_size) {
        return Err(LocalFileError::Invalid);
    }
    if crate::services::file_ops::file_snapshot(&path) != Some(before) {
        return Err(LocalFileError::Inaccessible);
    }
    Ok((path, size))
}

pub fn list_temp_files_in(temp_root: &Path) -> Vec<TempFileEntry> {
    let mut results = Vec::new();
    let (mp4_tmps, hls_dirs) = iter_temp_artifacts(temp_root);
    for tmp in mp4_tmps {
        let Ok(meta) = std::fs::symlink_metadata(&tmp) else {
            continue;
        };
        if meta.file_type().is_symlink() || !meta.is_file() || meta.len() == 0 {
            continue;
        }
        let size = meta.len();
        let name = tmp
            .file_name()
            .map(|n| n.to_string_lossy().into_owned())
            .unwrap_or_default();
        let stem = tmp
            .file_stem()
            .map(|s| s.to_string_lossy().into_owned())
            .unwrap_or_default();
        let vkey = extract_viewkey_from_artifact_name(&name, &stem);
        let mut checkpoint = read_download_checkpoint(&tmp);
        if checkpoint.as_ref().is_some_and(|cp| cp.viewkey != vkey) {
            checkpoint = None;
        }
        let mut saved_size = size;
        if let Some(cp) = checkpoint.as_ref()
            && cp.completed_ranges.is_some()
        {
            saved_size = cp.saved_bytes(saved_size);
            if saved_size == 0 {
                continue;
            }
        }
        let quality = checkpoint
            .as_ref()
            .map(|cp| cp.quality.clone())
            .unwrap_or_default();
        let verified = checkpoint
            .as_ref()
            .is_some_and(|cp| cp.has_usable_validator() && size <= cp.total);
        results.push(TempFileEntry {
            site: infer_temp_site(temp_root, &tmp),
            name,
            folder: infer_temp_folder(temp_root, &tmp),
            viewkey: vkey,
            size_bytes: saved_size,
            path: tmp.to_string_lossy().into_owned(),
            quality,
            verified_checkpoint: verified,
        });
    }
    for hls_dir in hls_dirs {
        let Ok(meta) = std::fs::symlink_metadata(&hls_dir) else {
            continue;
        };
        if meta.file_type().is_symlink() || !meta.is_dir() {
            continue;
        }
        let path_str = hls_dir.to_string_lossy().into_owned();
        let total_size = existing_temp_size(&path_str, temp_root);
        if total_size == 0 {
            continue;
        }
        let name = hls_dir
            .file_name()
            .map(|n| n.to_string_lossy().into_owned())
            .unwrap_or_default();
        let stem = hls_dir
            .file_stem()
            .map(|s| s.to_string_lossy().into_owned())
            .unwrap_or_default();
        let mut vkey = String::new();
        let mut quality = String::new();
        let mut verified = false;
        if let Some(meta_val) = read_hls_manifest(&hls_dir)
            && let Some(obj) = meta_val.as_object()
        {
            vkey = obj
                .get("viewkey")
                .and_then(Value::as_str)
                .unwrap_or("")
                .trim()
                .to_owned();
            let raw_q = obj
                .get("quality")
                .and_then(Value::as_str)
                .unwrap_or("")
                .trim();
            quality = if !raw_q.is_empty() && raw_q.bytes().all(|b| b.is_ascii_digit()) {
                format!("{raw_q}p")
            } else {
                raw_q.to_owned()
            };
            verified = !vkey.is_empty();
        }
        if vkey.is_empty() {
            vkey = extract_viewkey_from_artifact_name(&name, &stem);
        }
        results.push(TempFileEntry {
            site: infer_temp_site(temp_root, &hls_dir),
            name,
            folder: infer_temp_folder(temp_root, &hls_dir),
            viewkey: vkey,
            size_bytes: total_size,
            path: path_str,
            quality,
            verified_checkpoint: verified,
        });
    }
    results
}

pub fn count_temp_files_in(temp_root: &Path) -> usize {
    let (mp4_tmps, hls_dirs) = iter_temp_artifacts(temp_root);
    let mut count = 0usize;
    for tmp in mp4_tmps {
        let Ok(meta) = std::fs::symlink_metadata(&tmp) else {
            continue;
        };
        if meta.file_type().is_symlink() || !meta.is_file() || meta.len() == 0 {
            continue;
        }
        let size = meta.len();
        let name = tmp
            .file_name()
            .map(|n| n.to_string_lossy().into_owned())
            .unwrap_or_default();
        let stem = tmp
            .file_stem()
            .map(|s| s.to_string_lossy().into_owned())
            .unwrap_or_default();
        let vkey = extract_viewkey_from_artifact_name(&name, &stem);
        let mut checkpoint = read_download_checkpoint(&tmp);
        if checkpoint.as_ref().is_some_and(|cp| cp.viewkey != vkey) {
            checkpoint = None;
        }
        if let Some(cp) = checkpoint.as_ref()
            && cp.completed_ranges.is_some()
            && cp.saved_bytes(size) == 0
        {
            continue;
        }
        count += 1;
    }
    for hls_dir in hls_dirs {
        if hls_dir_has_segments(&hls_dir) {
            count += 1;
        }
    }
    count
}

pub fn clear_temp_files_in(temp_root: &Path) -> usize {
    let (mp4_tmps, hls_dirs) = iter_temp_artifacts(temp_root);
    let mut removed = 0usize;
    for tmp in mp4_tmps {
        if std::fs::remove_file(&tmp).is_ok() {
            removed += 1;
        }
        remove_download_checkpoint(&tmp);
    }
    for hls_dir in hls_dirs {
        let Ok(meta) = std::fs::symlink_metadata(&hls_dir) else {
            continue;
        };
        if !meta.file_type().is_symlink()
            && meta.is_dir()
            && std::fs::remove_dir_all(&hls_dir).is_ok()
        {
            removed += 1;
        }
    }
    removed
}

/// Inspect a job item's `temp_path` and validate whether a resumable checkpoint
/// exists on disk. Returns `(temp_path, bytes_downloaded, quality, is_hls)`.
pub fn retry_checkpoint(
    temp_path: &str,
    temp_root: &Path,
    viewkey: &str,
) -> (String, i64, String, bool) {
    let raw = temp_path.trim();
    if raw.is_empty() {
        return (String::new(), 0, String::new(), false);
    }
    let path = PathBuf::from(raw);
    let Ok(meta) = std::fs::symlink_metadata(&path) else {
        return (String::new(), 0, String::new(), false);
    };
    if meta.file_type().is_symlink() || !is_within_directory(&path, temp_root) {
        return (String::new(), 0, String::new(), false);
    }
    if meta.is_dir() && raw.ends_with(".hls") {
        let size = media_dir_size(&path);
        if size == 0 {
            return (String::new(), 0, String::new(), false);
        }
        let mut quality = String::new();
        if let Some(manifest) = read_hls_manifest(&path)
            && let Some(obj) = manifest.as_object()
        {
            let m_vk = obj.get("viewkey").and_then(Value::as_str).unwrap_or("");
            if !viewkey.is_empty() && !m_vk.is_empty() && m_vk != viewkey {
                return (String::new(), 0, String::new(), false);
            }
            let raw_q = obj
                .get("quality")
                .and_then(Value::as_str)
                .unwrap_or("")
                .trim();
            quality = if !raw_q.is_empty() && raw_q.bytes().all(|b| b.is_ascii_digit()) {
                format!("{raw_q}p")
            } else {
                raw_q.to_owned()
            };
        }
        return (raw.to_owned(), size as i64, quality, true);
    }
    if meta.is_file() {
        let size = meta.len();
        if size == 0 {
            return (String::new(), 0, String::new(), false);
        }
        let cp = read_download_checkpoint(&path);
        if let Some(c) = &cp
            && ((!viewkey.is_empty() && c.viewkey != viewkey) || size > c.total)
        {
            return (String::new(), 0, String::new(), false);
        }
        let mut saved = size;
        if let Some(c) = cp.as_ref()
            && c.completed_ranges.is_some()
        {
            saved = c.saved_bytes(saved);
            if saved == 0 {
                return (String::new(), 0, String::new(), false);
            }
        }
        let quality = cp
            .filter(|c| c.has_usable_validator())
            .map(|c| c.quality)
            .unwrap_or_default();
        return (raw.to_owned(), saved as i64, quality, false);
    }
    (String::new(), 0, String::new(), false)
}

/// Build `item_resets` patch map passed to `repo.requeue_job_in_place`.
pub fn build_resume_item_resets(
    items: &[Map<String, Value>],
    temp_root: &Path,
) -> HashMap<i64, Map<String, Value>> {
    let mut resets = HashMap::new();
    for item in items {
        let Some(item_id) = item.get("id").and_then(Value::as_i64) else {
            continue;
        };
        let viewkey = item.get("viewkey").and_then(Value::as_str).unwrap_or("");
        let temp_path = item.get("temp_path").and_then(Value::as_str).unwrap_or("");
        let (verified_temp, saved_bytes, _, _) = retry_checkpoint(temp_path, temp_root, viewkey);
        let mut patch = Map::new();
        patch.insert("temp_path".to_owned(), Value::String(verified_temp));
        patch.insert("bytes_downloaded".to_owned(), Value::from(saved_bytes));
        resets.insert(item_id, patch);
    }
    resets
}

pub fn json_str<'a>(map: &'a Map<String, Value>, key: &str) -> &'a str {
    map.get(key).and_then(Value::as_str).unwrap_or("")
}

pub fn json_i64(map: &Map<String, Value>, key: &str) -> i64 {
    match map.get(key) {
        Some(Value::Number(n)) => n
            .as_i64()
            .or_else(|| n.as_u64().and_then(|v| i64::try_from(v).ok()))
            .unwrap_or(0),
        Some(Value::Bool(b)) => i64::from(*b),
        Some(Value::String(s)) => s.trim().parse::<i64>().unwrap_or(0),
        _ => 0,
    }
}

pub fn json_bool(map: &Map<String, Value>, key: &str) -> bool {
    match map.get(key) {
        Some(Value::Bool(b)) => *b,
        Some(Value::Number(n)) => n.as_i64().unwrap_or(0) != 0,
        Some(Value::String(s)) => !s.trim().is_empty() && s.trim() != "0" && s.trim() != "false",
        _ => false,
    }
}

pub fn parse_string_list(value: Option<&Value>) -> Vec<String> {
    value
        .and_then(Value::as_array)
        .map(|arr| {
            arr.iter()
                .filter_map(|v| match v {
                    Value::String(s) => {
                        let t = s.trim();
                        if t.is_empty() {
                            None
                        } else {
                            Some(t.to_owned())
                        }
                    }
                    Value::Number(n) => Some(n.to_string()),
                    _ => None,
                })
                .collect()
        })
        .unwrap_or_default()
}

pub fn parse_i64_list(value: Option<&Value>) -> Vec<i64> {
    value
        .and_then(Value::as_array)
        .map(|arr| {
            arr.iter()
                .filter_map(|v| match v {
                    Value::Number(n) => n.as_i64(),
                    Value::String(s) => s.trim().parse::<i64>().ok(),
                    _ => None,
                })
                .collect()
        })
        .unwrap_or_default()
}

/// Remove empty parent directories under `root` (never removing `root` itself).
pub fn prune_empty_parents(path: &Path, root: &Path) {
    let Ok(root_canon) = root.canonicalize() else {
        return;
    };
    let mut current = path.parent().map(Path::to_path_buf);
    while let Some(dir) = current {
        let Ok(dir_canon) = dir.canonicalize() else {
            break;
        };
        if dir_canon == root_canon || !dir_canon.starts_with(&root_canon) {
            break;
        }
        if std::fs::remove_dir(&dir).is_err() {
            break;
        }
        current = dir.parent().map(Path::to_path_buf);
    }
}

pub fn format_export_lines(urls: &[String]) -> String {
    let mut seen = HashSet::new();
    let mut out = Vec::new();
    for url in urls {
        let clean = url.trim();
        if !clean.is_empty() && seen.insert(clean.to_owned()) {
            out.push(clean.to_owned());
        }
    }
    if out.is_empty() {
        String::new()
    } else {
        format!("{}\n", out.join("\n"))
    }
}
