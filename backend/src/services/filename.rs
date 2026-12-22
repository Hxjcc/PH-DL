//! Filename sanitization, published-date normalization, and video file
//! integrity validation.
//!
//! Semantic port of `backend/app/services/filename.py`.

use std::fs::File;
use std::io::{Read, Seek, SeekFrom};
use std::path::Path;
use std::sync::LazyLock;

use chrono::NaiveDate;
use regex::Regex;

const MP4_LIKE_EXTS: &[&str] = &[".mp4", ".m4v", ".mov"];
const TS_LIKE_EXTS: &[&str] = &[".ts", ".mts"];
const TEMP_WRAPPER_EXTS: &[&str] = &[".tmp", ".part"];

static ISO_DATE_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"\A\s*(\d{4})-(\d{2})-(\d{2})(?:[T\s].*)?\z").expect("ISO date regex must compile")
});
static US_DATE_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"\A\s*(\d{1,2})/(\d{1,2})/(\d{4})\s*\z").expect("US date regex must compile")
});
static CDN_VIDEO_DATE_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"/videos/(\d{4})(\d{2})/(\d{2})/").expect("CDN video date regex must compile")
});
static DATE_PREFIX_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"\A(?:\d{4}-\d{2}-\d{2}[_\s-]|\[\d{4}-\d{2}-\d{2}\])")
        .expect("date prefix regex must compile")
});
static WINDOWS_DEVICE_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?i)\A(?:CON|PRN|AUX|NUL|(?:COM|LPT)[1-9¹²³])\z")
        .expect("windows device regex must compile")
});
static QUALITY_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"(?i)\A(\d+)p?\z").expect("quality regex must compile"));
static VIEWKEY_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"\A[A-Za-z0-9_-]{1,128}\z").expect("viewkey regex must compile"));
static REMOTE_QUALITY_SUFFIX_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?i)\A(?:\d{1,5}p?|download)\z").expect("remote quality suffix regex must compile")
});

fn effective_video_suffix(path: &Path) -> String {
    let Some(name) = path.file_name() else {
        return String::new();
    };
    let name = name.to_string_lossy();
    let mut suffixes: Vec<String> = name
        .split('.')
        .skip(1)
        .map(|part| format!(".{}", part.to_lowercase()))
        .collect();
    while suffixes
        .last()
        .is_some_and(|suffix| TEMP_WRAPPER_EXTS.contains(&suffix.as_str()))
    {
        suffixes.pop();
    }
    suffixes.pop().unwrap_or_default()
}

/// Split a filename into `(stem, extension)` like `os.path.splitext`.
fn split_extension(filename: &str) -> (&str, &str) {
    let base_start = filename
        .rfind(['/', '\\'])
        .map(|index| index + 1)
        .unwrap_or(0);
    let base = &filename[base_start..];
    let Some(dot_rel) = base.rfind('.') else {
        return (filename, "");
    };
    if dot_rel == 0 || base[..dot_rel].chars().all(|ch| ch == '.') {
        return (filename, "");
    }
    let dot_abs = base_start + dot_rel;
    (&filename[..dot_abs], &filename[dot_abs..])
}

/// Sanitize a single filename component (default max 200 bytes).
pub fn sanitize_filename(name: &str, max_bytes: usize) -> String {
    let mut cleaned: String = name
        .chars()
        .filter(|&ch| {
            !matches!(ch, '\\' | '/' | '*' | '?' | ':' | '"' | '<' | '>' | '|')
                && (ch as u32) > 0x1f
        })
        .collect();
    cleaned = cleaned.trim().to_owned();
    cleaned = cleaned.trim_end_matches([' ', '.']).to_owned();

    let partition_prefix = cleaned.split('.').next().unwrap_or("").trim_end();
    if WINDOWS_DEVICE_RE.is_match(partition_prefix) {
        cleaned = format!("_{cleaned}");
    }

    let (mut name_part, mut ext_part) = split_extension(&cleaned);
    let mut ext_bytes = ext_part.len();
    if ext_bytes > max_bytes / 2 {
        name_part = &cleaned;
        ext_part = "";
        ext_bytes = 0;
    }

    let mut out = String::new();
    let mut used = 0usize;
    for ch in name_part.chars() {
        let ch_len = ch.len_utf8();
        if used + ch_len + ext_bytes > max_bytes {
            break;
        }
        out.push(ch);
        used += ch_len;
    }

    let final_base = out.trim().trim_end_matches([' ', '.']).to_owned();
    if final_base.is_empty() {
        let ext = if ext_part.is_empty() {
            ".mp4"
        } else {
            ext_part
        };
        return format!("downloaded_video{ext}");
    }
    format!("{final_base}{ext_part}")
}

/// Convenience alias with the default 200-byte budget.
pub fn sanitize_filename_component(name: &str) -> String {
    sanitize_filename(name, 200)
}

/// Build the video filename stem `"<title> [<viewkey>]"`.
pub fn video_filename_base(title: &str, viewkey: &str) -> String {
    let source = if title.is_empty() { viewkey } else { title };
    let max_bytes = 220usize.saturating_sub(viewkey.len()).min(180);
    let safe_title = sanitize_filename(source, max_bytes);
    format!("{safe_title} [{viewkey}]")
}

/// Build a complete `.mp4` video filename.
pub fn build_video_filename(title: &str, viewkey: &str) -> String {
    format!("{}.mp4", video_filename_base(title, viewkey))
}

/// Build the default partial download filename (`<base>.mp4.tmp`).
pub fn build_temp_filename(title: &str, viewkey: &str) -> String {
    format!("{}.mp4.tmp", video_filename_base(title, viewkey))
}

/// Build a temporary filename with an explicit suffix.
pub fn build_temp_filename_with_suffix(title: &str, viewkey: &str, suffix: &str) -> String {
    format!("{}{}", video_filename_base(title, viewkey), suffix)
}

/// Return true when `path` resolves inside `root`.
pub fn is_within_directory<P: AsRef<Path>, R: AsRef<Path>>(path: P, root: R) -> bool {
    let Ok(path) = path.as_ref().canonicalize() else {
        return false;
    };
    let Ok(root) = root.as_ref().canonicalize() else {
        return false;
    };
    path.starts_with(root)
}

fn valid_date_str(year: i32, month: u32, day: u32) -> String {
    if !(1990..=2100).contains(&year) {
        return String::new();
    }
    match NaiveDate::from_ymd_opt(year, month, day) {
        Some(date) => date.format("%Y-%m-%d").to_string(),
        None => String::new(),
    }
}

/// Normalize ISO dates/timestamps or MM/DD/YYYY strings into `YYYY-MM-DD`.
pub fn normalize_published_date(raw: Option<&str>) -> String {
    let text = raw.unwrap_or("").trim();
    if text.is_empty() {
        return String::new();
    }
    if let Some(captures) = ISO_DATE_RE.captures(text) {
        let year = captures[1].parse::<i32>().unwrap_or(0);
        let month = captures[2].parse::<u32>().unwrap_or(0);
        let day = captures[3].parse::<u32>().unwrap_or(0);
        return valid_date_str(year, month, day);
    }
    if let Some(captures) = US_DATE_RE.captures(text) {
        let year = captures[3].parse::<i32>().unwrap_or(0);
        let month = captures[1].parse::<u32>().unwrap_or(0);
        let day = captures[2].parse::<u32>().unwrap_or(0);
        return valid_date_str(year, month, day);
    }
    String::new()
}

/// Convenience helper accepting a plain string.
pub fn normalize_published_date_str(raw: &str) -> String {
    normalize_published_date(Some(raw))
}

/// Extract the upload calendar date from CDN paths like `/videos/202610/05/`.
pub fn extract_date_from_cdn_url(text: Option<&str>) -> String {
    let raw = text.unwrap_or("");
    if !raw.contains("/videos/") {
        return String::new();
    }
    let Some(captures) = CDN_VIDEO_DATE_RE.captures(raw) else {
        return String::new();
    };
    let year = captures[1].parse::<i32>().unwrap_or(0);
    let month = captures[2].parse::<u32>().unwrap_or(0);
    let day = captures[3].parse::<u32>().unwrap_or(0);
    valid_date_str(year, month, day)
}

/// Convenience helper accepting a plain string.
pub fn extract_date_from_cdn_url_str(raw: &str) -> String {
    extract_date_from_cdn_url(Some(raw))
}

fn split_remote_path(remote_path: &str) -> (&str, &str) {
    let raw = remote_path.trim();
    if let Some((prefix, name)) = raw.rsplit_once('/') {
        return (prefix, name);
    }
    if let Some((prefix, name)) = raw.rsplit_once(':') {
        return (prefix, name);
    }
    ("", raw)
}

/// Split the trailing ` [viewkey]` marker (plus an optional `.quality`/`.idx`
/// conflict suffix) from a video stem. Returns the title part and the full
/// suffix that must be kept verbatim when truncating.
fn split_viewkey_suffix(stem: &str) -> (&str, String) {
    let Some((before, tail)) = stem.rsplit_once(" [") else {
        return (stem, String::new());
    };
    let Some((key, after_bracket)) = tail.split_once(']') else {
        return (stem, String::new());
    };
    if !VIEWKEY_RE.is_match(key) {
        return (stem, String::new());
    }
    if !after_bracket.is_empty() {
        let Some(rest) = after_bracket.strip_prefix('.') else {
            return (stem, String::new());
        };
        let parts: Vec<&str> = rest.split('.').collect();
        let Some(quality) = parts.first() else {
            return (stem, String::new());
        };
        if !REMOTE_QUALITY_SUFFIX_RE.is_match(quality) || parts.len() > 2 {
            return (stem, String::new());
        }
        if let Some(index) = parts.get(1)
            && (index.is_empty() || !index.chars().all(|ch| ch.is_ascii_digit()))
        {
            return (stem, String::new());
        }
    }
    (before, format!(" [{key}]{after_bracket}"))
}

/// Normalize a remote path for collision detection: unified separators,
/// collapsed redundant slashes, and case-insensitive cloud filesystems.
pub fn normalize_remote_path_key(remote_path: &str) -> String {
    let mut out = String::with_capacity(remote_path.len());
    let mut previous_slash = false;
    for ch in remote_path.trim().chars() {
        let ch = if ch == '\\' { '/' } else { ch };
        if ch == '/' {
            if previous_slash {
                continue;
            }
            previous_slash = true;
        } else {
            previous_slash = false;
        }
        out.push(ch);
    }
    let trimmed = out.trim_matches('/');
    if let Some((remote, rest)) = trimmed.split_once(":/") {
        format!("{remote}:{}", rest.trim_start_matches('/')).to_lowercase()
    } else {
        trimmed.to_lowercase()
    }
}

/// Return true when the basename already begins with a `YYYY-MM-DD` prefix.
pub fn has_date_prefix(filename_or_path: Option<&str>) -> bool {
    let raw = filename_or_path.unwrap_or("");
    let (_, name) = split_remote_path(raw);
    !name.is_empty() && DATE_PREFIX_RE.is_match(name)
}

/// Prefix a remote filename with `YYYY-MM-DD_` idempotently while keeping
/// byte length safe.
pub fn format_remote_video_filename(
    local_filename: &str,
    published_at: Option<&str>,
    max_bytes: usize,
) -> String {
    let name = local_filename.trim();
    let date_str = normalize_published_date(published_at);
    if name.is_empty() || date_str.is_empty() || has_date_prefix(Some(name)) {
        return name.to_owned();
    }

    let prefix = format!("{date_str}_");
    let candidate = format!("{prefix}{name}");
    if candidate.len() <= max_bytes {
        return candidate;
    }

    let (stem, ext) = split_extension(name);
    let (title_part, suffix_tag) = split_viewkey_suffix(stem);

    let reserved = prefix.len() + suffix_tag.len() + ext.len();
    let budget = if suffix_tag.is_empty() {
        max_bytes.saturating_sub(reserved).max(16)
    } else {
        max_bytes.saturating_sub(reserved)
    };
    let mut kept = String::new();
    let mut used = 0usize;
    for ch in title_part.chars() {
        let ch_len = ch.len_utf8();
        if used + ch_len > budget {
            break;
        }
        kept.push(ch);
        used += ch_len;
    }
    let trimmed_title = kept.trim().trim_end_matches([' ', '.']).to_owned();
    if !trimmed_title.is_empty() {
        return format!("{prefix}{trimmed_title}{suffix_tag}{ext}");
    }
    if !suffix_tag.is_empty() {
        return format!("{prefix}{suffix_tag}{ext}");
    }
    format!("{prefix}video{ext}")
}

/// Normalize quality strings like `"1080p"` / `"1080"` to `"1080"`.
pub fn normalized_quality(quality: &str) -> String {
    let trimmed = quality.trim();
    let Some(captures) = QUALITY_RE.captures(trimmed) else {
        return String::new();
    };
    let digits = &captures[1];
    match digits.parse::<u64>() {
        Ok(value) if value > 0 => digits.to_owned(),
        _ => String::new(),
    }
}

/// Build the per-target folder name matching `_target_folder_name` in the
/// Python task manager.
pub fn safe_folder_name(
    username: Option<&str>,
    target_type: &str,
    site: &str,
    page_url: Option<&str>,
) -> String {
    let target_type = if target_type.trim().is_empty() {
        "model"
    } else {
        target_type.trim()
    }
    .to_lowercase();
    let site =
        if site.trim().eq_ignore_ascii_case("xhamster") || site.trim().eq_ignore_ascii_case("xh") {
            "xhamster"
        } else {
            "pornhub"
        };
    let base = if target_type == "liked" {
        "My_Liked_Videos".to_owned()
    } else if site == "xhamster" && target_type == "favorites" {
        "My_Favorites".to_owned()
    } else {
        let clean = sanitize_filename(
            username
                .filter(|value| !value.is_empty())
                .unwrap_or("Ungrouped"),
            200,
        );
        if target_type == "favorites" {
            format!("{clean}_favorites")
        } else {
            clean
        }
    };
    if site == "xhamster" && crate::parsers::xhamster::url::is_xhamster_short_url(page_url) {
        return format!("{base}/shorts");
    }
    base
}

fn looks_like_mp4(path: &Path) -> bool {
    let Ok(mut file) = File::open(path) else {
        return false;
    };
    let Ok(metadata) = file.metadata() else {
        return false;
    };
    let size = metadata.len();
    let mut offset: u64 = 0;
    let mut required: std::collections::BTreeSet<[u8; 4]> =
        [*b"ftyp", *b"moov", *b"mdat"].into_iter().collect();

    while offset < size {
        if file.seek(SeekFrom::Start(offset)).is_err() {
            return false;
        }
        let mut header = [0u8; 8];
        if file.read_exact(&mut header).is_err() {
            return false;
        }
        let kind = [header[4], header[5], header[6], header[7]];
        let mut box_size = u32::from_be_bytes([header[0], header[1], header[2], header[3]]) as u64;
        let mut header_size: u64 = 8;
        if box_size == 1 {
            let mut extended = [0u8; 8];
            if file.read_exact(&mut extended).is_err() {
                return false;
            }
            box_size = u64::from_be_bytes(extended);
            header_size = 16;
        } else if box_size == 0 {
            box_size = size - offset;
        }
        if &kind == b"uuid" {
            header_size += 16;
        }
        if box_size < header_size || offset.saturating_add(box_size) > size {
            return false;
        }
        let payload_size = box_size - header_size;
        if (&kind == b"ftyp" && payload_size >= 8)
            || ((&kind == b"moov" || &kind == b"mdat") && payload_size > 0)
        {
            required.remove(&kind);
        }
        offset += box_size;
    }
    required.is_empty()
}

pub fn looks_like_ts(path: &Path) -> bool {
    const PACKET_SIZE: usize = 188;
    let Ok(mut file) = File::open(path) else {
        return false;
    };
    let mut probe = vec![0u8; PACKET_SIZE * 6];
    let read = match file.read(&mut probe) {
        Ok(read) => read,
        Err(_) => return false,
    };
    probe.truncate(read);
    if probe.len() < PACKET_SIZE * 3 {
        return false;
    }
    let max_packets = (probe.len() / PACKET_SIZE).min(5);
    for offset in 0..PACKET_SIZE.min(probe.len()) {
        let mut sync_count = 0usize;
        for idx in 0..max_packets {
            let pos = offset + idx * PACKET_SIZE;
            if pos >= probe.len() || probe[pos] != 0x47 {
                break;
            }
            sync_count += 1;
        }
        if sync_count >= 3 {
            return true;
        }
    }
    false
}

/// Validate a local video file size and container structure.
pub fn is_valid_video_file(path: &Path, min_size_bytes: u64, expected_size: Option<u64>) -> bool {
    let Ok(metadata) = std::fs::metadata(path) else {
        return false;
    };
    if !metadata.is_file() {
        return false;
    }
    let size = metadata.len();
    if size < min_size_bytes.max(1) || expected_size.is_some_and(|expected| size != expected) {
        return false;
    }
    let suffix = effective_video_suffix(path);
    if MP4_LIKE_EXTS.contains(&suffix.as_str()) {
        return looks_like_mp4(path);
    }
    if TS_LIKE_EXTS.contains(&suffix.as_str()) {
        return looks_like_ts(path);
    }
    true
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn date_helpers_match_python_behavior() {
        assert_eq!(
            normalize_published_date(Some("2026-10-05T10:35:49+00:00")),
            "2026-10-05"
        );
        assert_eq!(normalize_published_date(Some("10/05/2026")), "2026-10-05");
        assert_eq!(normalize_published_date(Some("2026-02-31")), "");
        assert_eq!(
            extract_date_from_cdn_url(Some(
                "https://ew.phncdn.com/c6541/videos/202611/18/69678175/180P_225K.webm"
            )),
            "2026-11-18"
        );
    }

    #[test]
    fn filename_sanitization_handles_devices_and_byte_caps() {
        assert_eq!(sanitize_filename("CON.txt", 200), "_CON.txt");
        assert_eq!(sanitize_filename("  a/b:c*d?e  ", 200), "abcde");
        assert_eq!(sanitize_filename("....", 200), "downloaded_video.mp4");
        assert_eq!(normalized_quality("1080p"), "1080");
        assert_eq!(normalized_quality("0p"), "");
    }

    #[test]
    fn remote_filename_prefix_is_idempotent_and_byte_safe() {
        assert!(!has_date_prefix(Some("Clip Title [vk1].mp4")));
        assert!(has_date_prefix(Some(
            "pikpak:Pornhub/alice/2026-10-05_Clip Title [vk1].mp4"
        )));
        assert!(has_date_prefix(Some("[2026-10-05] Clip [vk1].mp4")));
        assert_eq!(
            format_remote_video_filename(
                "Clip Title [vk1].mp4",
                Some("2026-10-05T10:35:49+00:00"),
                240
            ),
            "2026-10-05_Clip Title [vk1].mp4"
        );
        let long_name = format!("{} [vk_long].mp4", "超长标题".repeat(25));
        let capped = format_remote_video_filename(&long_name, Some("2026-10-05"), 120);
        assert!(capped.starts_with("2026-10-05_"));
        assert!(capped.ends_with(" [vk_long].mp4"));
        assert!(capped.len() <= 120);
    }

    #[test]
    fn remote_filename_keeps_viewkey_and_quality_suffixes_under_truncation() {
        let title = "A".repeat(180);
        let chinese = "中".repeat(61);
        for base in [title, chinese] {
            let mut names = Vec::new();
            for (index, suffix) in ["", ".1080p", ".1080p.2"].iter().enumerate() {
                let viewkey = format!("vk{index}00000000001");
                let local = format!("{} [{viewkey}]{suffix}.mp4", base);
                let remote = format_remote_video_filename(&local, Some("2026-10-01"), 200);
                assert!(remote.starts_with("2026-10-01_"), "{remote}");
                assert!(
                    remote.ends_with(&format!(" [{viewkey}]{suffix}.mp4")),
                    "{remote}"
                );
                names.push(remote);
            }
            assert_eq!(names.len(), 3);
            for (left, right) in [(0, 1), (0, 2), (1, 2)] {
                assert_ne!(names[left], names[right]);
            }
        }
        // Even an unreasonably small cap must keep the complete key marker.
        let tiny = format_remote_video_filename(
            "LongTitle [vkABC123].1080p.2.mp4",
            Some("2026-10-01"),
            16,
        );
        assert_eq!(tiny, "2026-10-01_ [vkABC123].1080p.2.mp4");
        assert_eq!(
            normalize_remote_path_key("pikpak:Pornhub\\Alice//2026-10-01_Foo.MP4"),
            "pikpak:pornhub/alice/2026-10-01_foo.mp4"
        );
        assert_eq!(
            normalize_remote_path_key("pikpak:/Pornhub/Alice/File.mp4"),
            normalize_remote_path_key("pikpak:Pornhub\\alice\\FILE.MP4")
        );
    }
}
