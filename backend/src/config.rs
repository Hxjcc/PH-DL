//! Environment settings (`PHDL_*`), runtime configuration, validation, and redaction.

use std::collections::{HashMap, HashSet};
use std::net::IpAddr;
use std::path::{Component, Path, PathBuf};
use std::sync::LazyLock;

use base64::Engine as _;
use ipnet::IpNet;
use rand::RngCore;
use regex::Regex;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use thiserror::Error;

use crate::redaction::redact_diagnostic;
use crate::urlsplit::{parse_qsl, unquote, urlsplit};

/// Placeholder sent to the frontend in place of sensitive settings.
pub const REDACTED_PLACEHOLDER: &str = "********";

/// Runtime settings fields that always contain secrets.
pub const SENSITIVE_RUNTIME_FIELDS: [&str; 6] = [
    "ph_password",
    "ph_cookie",
    "xh_password",
    "xh_cookie",
    "serverchan_send_key",
    "yescaptcha_client_key",
];

static SECRET_FLAGS_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?i)--[\w-]*(?:password|pass|token|header|secret|credential|(?:^|-)key)[\w-]*")
        .expect("secret flags regex must compile")
});
static EXTRA_FLAG_URL_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r#"(?i)[a-z][a-z\d+.-]*://[^\s"'<>]+"#).expect("extra flag url regex must compile")
});
static EXTRA_FLAG_SECRET_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r#"(?i)\b(?:token|key|pass(?:word)?|secret|auth)=([^&\s"'<>;]+)"#)
        .expect("extra flag secret regex must compile")
});
static AUTH_COOKIE_NAME_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(
        r"(?i)(?:^|[_-])(sess|session|sid|token|auth|key|secret|hash|login|uid|ss|il|at|rt|jwt|csrf|xsrf|prs|bs|ua)(?:$|[_-])",
    )
    .expect("auth cookie name regex must compile")
});
static NON_SECRET_COOKIE_VALUE_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"^[\d._:/-]+$").expect("non-secret cookie value regex must compile")
});
static SERVERCHAN_PUSH_HOST_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"^(?:[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?\.)+push\.ft07\.com$")
        .expect("serverchan push host regex must compile")
});
static BENIGN_COOKIE_VALUES: &[&str] = &[
    "true", "false", "accepted", "rejected", "disabled", "enabled", "desktop", "mobile",
    "straight", "default", "english", "chinese",
];

/// Passwords rejected by the startup guard unless explicitly overridden.
pub const INSECURE_DEFAULT_PASSWORDS: [&str; 2] = ["admin", "change-me-strong-password"];

#[derive(Debug, Error, PartialEq, Eq)]
pub enum ConfigError {
    #[error("PHDL_ADMIN_PASSWORD 必须设置为非空且非默认的管理员密码。")]
    InsecureAdminPassword,
}

/// Validate the configured admin password, mirroring `backend/app/main.py`.
pub fn validate_admin_password(password: &str, allow_insecure: bool) -> Result<(), ConfigError> {
    let trimmed = password.trim();
    if !allow_insecure && (trimmed.is_empty() || INSECURE_DEFAULT_PASSWORDS.contains(&trimmed)) {
        return Err(ConfigError::InsecureAdminPassword);
    }
    Ok(())
}

/// Startup environment settings loaded from `PHDL_*` variables and `.env` files.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EnvSettings {
    pub data_dir: PathBuf,
    pub admin_password: String,
    pub allow_insecure_default_password: bool,
    pub rclone_bin: String,
    pub secret_key: String,
    pub host: String,
    pub port: u16,
    pub cookie_secure: bool,
    pub allowed_origins: String,
    pub trusted_proxies: String,
    pub enable_docs: bool,
    pub session_ttl_hours: u32,
    pub upload_buffer_budget_mb: String,
}

impl Default for EnvSettings {
    fn default() -> Self {
        Self::from_lookup(|_| None)
    }
}

impl EnvSettings {
    /// Load settings from the process environment with `.env` file fallbacks.
    pub fn from_env() -> Self {
        let dotenv_values = load_env_files();
        Self::from_lookup(|key| {
            std::env::var(key)
                .ok()
                .or_else(|| dotenv_values.get(key).cloned())
        })
    }

    /// Load settings from an arbitrary key lookup (useful for tests).
    pub fn from_lookup<F>(lookup: F) -> Self
    where
        F: Fn(&str) -> Option<String>,
    {
        let data_dir = lookup("PHDL_DATA_DIR")
            .filter(|value| !value.trim().is_empty())
            .map(PathBuf::from)
            .unwrap_or_else(default_data_dir);

        let port = lookup("PHDL_PORT")
            .and_then(|value| value.trim().parse::<u16>().ok())
            .unwrap_or(8000);
        let session_ttl_hours = lookup("PHDL_SESSION_TTL_HOURS")
            .and_then(|value| value.trim().parse::<u32>().ok())
            .unwrap_or(168);

        Self {
            data_dir,
            admin_password: lookup("PHDL_ADMIN_PASSWORD").unwrap_or_default(),
            allow_insecure_default_password: lookup_bool(
                &lookup,
                "PHDL_ALLOW_INSECURE_DEFAULT_PASSWORD",
                false,
            ),
            rclone_bin: lookup("PHDL_RCLONE_BIN").unwrap_or_else(|| "rclone".to_owned()),
            secret_key: lookup("PHDL_SECRET_KEY").unwrap_or_default(),
            host: lookup("PHDL_HOST").unwrap_or_else(|| "0.0.0.0".to_owned()),
            port,
            cookie_secure: lookup_bool(&lookup, "PHDL_COOKIE_SECURE", false),
            allowed_origins: lookup("PHDL_ALLOWED_ORIGINS").unwrap_or_default(),
            trusted_proxies: lookup("PHDL_TRUSTED_PROXIES").unwrap_or_default(),
            enable_docs: lookup_bool(&lookup, "PHDL_ENABLE_DOCS", false),
            session_ttl_hours,
            upload_buffer_budget_mb: lookup("PHDL_UPLOAD_BUFFER_BUDGET_MB").unwrap_or_default(),
        }
    }

    /// Refuse startup with an empty or well-known default admin password.
    pub fn validate_startup(&self) -> Result<(), ConfigError> {
        validate_admin_password(&self.admin_password, self.allow_insecure_default_password)
    }

    pub fn resolved_data_dir(&self) -> PathBuf {
        let expanded = expand_tilde(&self.data_dir);
        let absolute = if expanded.is_absolute() {
            expanded
        } else {
            match std::env::current_dir() {
                Ok(cwd) => cwd.join(expanded),
                Err(_) => expanded,
            }
        };
        normalize_path(absolute)
    }

    pub fn db_path(&self) -> PathBuf {
        self.resolved_data_dir().join("phdl.db")
    }

    pub fn downloads_dir(&self) -> PathBuf {
        self.resolved_data_dir().join("downloads")
    }

    pub fn temp_dir(&self) -> PathBuf {
        self.resolved_data_dir().join("temp")
    }

    pub fn logs_dir(&self) -> PathBuf {
        self.resolved_data_dir().join("logs")
    }

    pub fn ensure_dirs(&self) -> std::io::Result<()> {
        let data_dir = self.resolved_data_dir();
        std::fs::create_dir_all(&data_dir)?;
        std::fs::create_dir_all(data_dir.join("downloads"))?;
        std::fs::create_dir_all(data_dir.join("temp"))?;
        std::fs::create_dir_all(data_dir.join("logs"))?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let _ = std::fs::set_permissions(&data_dir, std::fs::Permissions::from_mode(0o700));
        }
        Ok(())
    }

    pub fn parsed_allowed_origins(&self) -> Vec<String> {
        self.allowed_origins
            .split(',')
            .filter(|origin| !origin.trim().is_empty())
            .map(|origin| origin.trim().trim_end_matches('/').to_owned())
            .collect()
    }

    /// Read (or create) the persisted session-signing key in `data/.secret_key`.
    pub fn get_or_create_secret_key(&self) -> std::io::Result<String> {
        let configured = self.secret_key.trim();
        if !configured.is_empty() {
            return Ok(configured.to_owned());
        }
        self.ensure_dirs()?;
        let secret_file = self.resolved_data_dir().join(".secret_key");
        if secret_file.exists()
            && let Ok(content) = std::fs::read_to_string(&secret_file)
        {
            let stored = content.trim();
            if stored.chars().count() >= 32 {
                return Ok(stored.to_owned());
            }
        }
        let mut bytes = [0_u8; 48];
        rand::thread_rng().fill_bytes(&mut bytes);
        let generated = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(bytes);
        std::fs::write(&secret_file, &generated)?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let _ = std::fs::set_permissions(&secret_file, std::fs::Permissions::from_mode(0o600));
        }
        Ok(generated)
    }

    /// Parse `PHDL_TRUSTED_PROXIES` into CIDR networks matching Python's
    /// `parsed_trusted_proxies()` semantics.
    pub fn parsed_trusted_proxies(&self) -> Option<Vec<IpNet>> {
        let raw = self.trusted_proxies.trim();
        if raw.is_empty() {
            return None;
        }
        if matches!(
            raw.to_ascii_lowercase().as_str(),
            "none" | "off" | "false" | "0"
        ) {
            return Some(Vec::new());
        }
        let mut networks = Vec::new();
        for token in raw.split(',') {
            let part = token.trim();
            if part.is_empty() {
                continue;
            }
            if let Some(network) = parse_python_network(part) {
                networks.push(network);
            }
        }
        Some(networks)
    }
}

fn parse_python_network(part: &str) -> Option<IpNet> {
    if let Ok(network) = part.parse::<IpNet>() {
        return Some(network.trunc());
    }
    if let Ok(addr) = part.parse::<IpAddr>() {
        let prefix = if addr.is_ipv4() { 32 } else { 128 };
        return IpNet::new(addr, prefix).ok();
    }
    if let Some((addr_text, mask_text)) = part.split_once('/') {
        let addr = addr_text.parse::<IpAddr>().ok()?;
        if let Ok(prefix) = mask_text.parse::<u8>() {
            return IpNet::new(addr, prefix).ok().map(|net| net.trunc());
        }
        if let Ok(mask) = mask_text.parse::<IpAddr>() {
            return IpNet::with_netmask(addr, mask).ok().map(|net| net.trunc());
        }
    }
    None
}

/// Parse an `HH:MM` 24-hour time string.
pub fn parse_hhmm(time_str: &str) -> Option<(u8, u8)> {
    let text = time_str.trim();
    let (hour_text, minute_text) = text.split_once(':')?;
    if hour_text.is_empty()
        || hour_text.len() > 2
        || minute_text.is_empty()
        || minute_text.len() > 2
        || !hour_text.bytes().all(|b| b.is_ascii_digit())
        || !minute_text.bytes().all(|b| b.is_ascii_digit())
    {
        return None;
    }
    let hour: u8 = hour_text.parse().ok()?;
    let minute: u8 = minute_text.parse().ok()?;
    if hour < 24 && minute < 60 {
        Some((hour, minute))
    } else {
        None
    }
}

/// Normalize/validate a ServerChan API base URL.
pub fn normalize_serverchan_api_url(raw_url: &str) -> Result<String, String> {
    let url = raw_url.trim().trim_end_matches('/').to_owned();
    (|| -> Result<String, String> {
        if url.is_empty()
            || url.chars().any(|ch| {
                ch.is_whitespace() || (ch as u32) <= 0x1f || (ch as u32) == 0x7f || ch == '\\'
            })
        {
            return Err("serverchan_api_url 必须是官方 ServerChan HTTPS 地址".to_owned());
        }
        let parsed = urlsplit(&url)
            .map_err(|_| "serverchan_api_url 必须是官方 ServerChan HTTPS 地址".to_owned())?;
        let host = parsed.hostname().unwrap_or_default();
        let official = host == "sctapi.ftqq.com"
            || host == "sc.ftqq.com"
            || SERVERCHAN_PUSH_HOST_RE.is_match(&host);
        let port = parsed
            .port()
            .map_err(|_| "serverchan_api_url 必须是官方 ServerChan HTTPS 地址".to_owned())?;
        if parsed.scheme == "https"
            && official
            && matches!(port, None | Some(443))
            && !parsed.has_userinfo()
            && !url.contains('?')
            && !url.contains('#')
        {
            Ok(url.clone())
        } else {
            Err("serverchan_api_url 必须是官方 ServerChan HTTPS 地址".to_owned())
        }
    })()
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct SelectorSettings {
    pub list_page_main_containers: String,
    pub list_page_li_in_container: String,
    pub list_page_li_fallback: String,
    pub list_page_video_link_tag_primary: String,
    pub list_page_video_link_tag_fallback_href: String,
    pub list_page_video_image_for_title: String,
    pub list_page_video_span_div_for_title: String,
    pub detail_page_h1_titles: String,
    pub detail_page_og_title_meta: String,
    pub detail_page_title_tag: String,
    pub detail_page_uploader_container: String,
    pub detail_page_uploader_link_in_container: String,
    pub subs_page_main_container: String,
    pub subs_page_user_link_in_container: String,
    pub pornstar_page_video_container_check: String,
}

impl Default for SelectorSettings {
    fn default() -> Self {
        Self {
            list_page_main_containers: "ul.videos#videoSearchResult, div#videoCategory ul.videos, ul#searchResults.videos.video-listing.clear, ul.videos[data-type=\"pornstar\"], ul.videos.row-5-thumbs#mostRecentVideosSection, ul#mostRecentVideosSection, ul.videos.section-listing, ul#showAllChanelVideos, ul.videos.video-listing.clear.profileContent, ul.videos.video-listing.clear.playlistContent, div.container > ul.videos, ul#moreData.videos, ul#likedVideosSection.videos".to_owned(),
            list_page_li_in_container: "li.videoBox[data-video-vkey], li.pcVideoListItem[data-video-vkey], li.js-pop.videoblock.videoBox, li.pcVideoListItem.videoBox, li.videoBox, li.pcVideoListItem".to_owned(),
            list_page_li_fallback: "li[data-video-vkey], ul.videos > li[data-video-vkey], div.videoUList > ul > li.videoBox[data-video-vkey], ul.videos > li.videoBox, ul.videos > li.pcVideoListItem.videoblock, li.videoPreviewBg".to_owned(),
            list_page_video_link_tag_primary: "a[href*=\"view_video.php?viewkey=\"], a[href*=\"/video/show?viewkey=\"]".to_owned(),
            list_page_video_link_tag_fallback_href: "a[href*=\"viewkey=\"]".to_owned(),
            list_page_video_image_for_title: "img[alt]".to_owned(),
            list_page_video_span_div_for_title: "span.title, div.title, var.video_title".to_owned(),
            detail_page_h1_titles: "h1.title span.inlineFree, h1.video-title span.inlineFree, h1.title.straightTitle, h1.title, h1.video-title, span.inlineFree".to_owned(),
            detail_page_og_title_meta: "meta[property=\"og:title\"]".to_owned(),
            detail_page_title_tag: "title".to_owned(),
            detail_page_uploader_container: "div.userInfo, div.video-detailed-info, div.p_cnt".to_owned(),
            detail_page_uploader_link_in_container: "a[href*='/model/'], a[href*='/pornstar/'], a[href*='/users/'], a[href*='/user/']".to_owned(),
            subs_page_main_container: "ul#moreData, ul.userWidgetWrapperGrid".to_owned(),
            subs_page_user_link_in_container: "div.user-flag a.userLink[href]".to_owned(),
            pornstar_page_video_container_check: "div.profileVids".to_owned(),
        }
    }
}

impl SelectorSettings {
    pub fn split_list(&self, field_name: &str) -> Vec<String> {
        let value = match field_name {
            "list_page_main_containers" => &self.list_page_main_containers,
            "list_page_li_in_container" => &self.list_page_li_in_container,
            "list_page_li_fallback" => &self.list_page_li_fallback,
            "list_page_video_link_tag_primary" => &self.list_page_video_link_tag_primary,
            "list_page_video_link_tag_fallback_href" => {
                &self.list_page_video_link_tag_fallback_href
            }
            "list_page_video_image_for_title" => &self.list_page_video_image_for_title,
            "list_page_video_span_div_for_title" => &self.list_page_video_span_div_for_title,
            "detail_page_h1_titles" => &self.detail_page_h1_titles,
            "detail_page_og_title_meta" => &self.detail_page_og_title_meta,
            "detail_page_title_tag" => &self.detail_page_title_tag,
            "detail_page_uploader_container" => &self.detail_page_uploader_container,
            "detail_page_uploader_link_in_container" => {
                &self.detail_page_uploader_link_in_container
            }
            "subs_page_main_container" => &self.subs_page_main_container,
            "subs_page_user_link_in_container" => &self.subs_page_user_link_in_container,
            "pornstar_page_video_container_check" => &self.pornstar_page_video_container_check,
            _ => return Vec::new(),
        };
        value
            .split(',')
            .map(str::trim)
            .filter(|item| !item.is_empty())
            .map(str::to_owned)
            .collect()
    }
}

/// Dynamic settings stored in SQLite and editable from the WebUI.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct RuntimeSettings {
    // Authentication & Cookie
    pub ph_username: String,
    pub ph_password: String,
    pub ph_logged_in_username: String,
    pub ph_cookie: String,
    pub xh_username: String,
    pub xh_password: String,
    pub xh_cookie: String,
    pub xh_logged_in_username: String,
    pub account_avatar_version: String,

    // YesCaptcha (reCAPTCHA solver used by auto-login)
    pub yescaptcha_enabled: bool,
    pub yescaptcha_client_key: String,
    pub yescaptcha_ph_task_type: String,
    pub yescaptcha_xh_task_type: String,
    pub yescaptcha_timeout_seconds: f64,

    // Network & Retry
    pub proxy_url: String,
    pub request_timeout: f64,
    pub max_retries_page_fetch: i64,
    pub retry_delay_base: f64,
    pub retry_delay_max: f64,
    pub page_delay_min: f64,
    pub page_delay_max: f64,

    // Download & Backpressure
    pub max_concurrent_downloads: i64,
    pub max_concurrent_video_details: i64,
    pub max_concurrent_list_pages: i64,
    pub download_attempts: i64,
    pub min_file_size_bytes: i64,
    pub preferred_quality: String,
    pub xh_preferred_codec: String,
    pub upload_batch_size: i64,
    pub upload_workers: i64,
    pub max_pending_upload_files: i64,
    pub min_free_disk_gb: f64,

    // rclone Uploader
    pub uploader_enabled: bool,
    pub rclone_bin: String,
    pub rclone_remote: String,
    pub rclone_backup_remotes: String,
    pub rclone_remote_strategy: String,
    pub rclone_remote_base_dir: String,
    pub rclone_xh_remote_base_dir: String,
    pub rclone_transfers: i64,
    pub rclone_checkers: i64,
    pub rclone_pikpak_upload_concurrency: i64,
    pub rclone_pikpak_chunk_size: String,
    pub rclone_drive_chunk_size: String,
    pub rclone_drive_stop_on_upload_limit: bool,
    pub rclone_extra_flags: String,
    pub rclone_checksum_mode: String,
    pub rclone_ignore_checksum: bool,
    pub rclone_ignore_size: bool,
    pub rclone_verify_download: bool,
    pub rclone_tpslimit: i64,
    pub rclone_tpslimit_burst: i64,
    pub rclone_log_level: String,
    pub rclone_timeout_seconds: i64,

    // Auto-Update Scheduler
    pub schedule_enabled: bool,
    pub schedule_time: String,
    pub update_target_concurrency: i64,
    pub update_scan_mode: String,
    pub notify_if_no_updates: bool,

    // ServerChan Notification
    pub serverchan_enabled: bool,
    pub serverchan_send_key: String,
    pub serverchan_api_url: String,

    // CSS Selectors
    pub selectors: SelectorSettings,
}

impl Default for RuntimeSettings {
    fn default() -> Self {
        Self {
            ph_username: String::new(),
            ph_password: String::new(),
            ph_logged_in_username: String::new(),
            ph_cookie: String::new(),
            xh_username: String::new(),
            xh_password: String::new(),
            xh_cookie: String::new(),
            xh_logged_in_username: String::new(),
            account_avatar_version: String::new(),

            yescaptcha_enabled: false,
            yescaptcha_client_key: String::new(),
            yescaptcha_ph_task_type: "RecaptchaV2EnterpriseTaskProxyless".to_owned(),
            yescaptcha_xh_task_type: "RecaptchaV2TaskProxyless".to_owned(),
            yescaptcha_timeout_seconds: 300.0,

            proxy_url: String::new(),
            request_timeout: 30.0,
            max_retries_page_fetch: 3,
            retry_delay_base: 2.0,
            retry_delay_max: 10.0,
            page_delay_min: 0.5,
            page_delay_max: 1.5,

            max_concurrent_downloads: 4,
            max_concurrent_video_details: 6,
            max_concurrent_list_pages: 2,
            download_attempts: 3,
            min_file_size_bytes: 10240,
            preferred_quality: String::new(),
            xh_preferred_codec: "h264".to_owned(),
            upload_batch_size: 1,
            upload_workers: 3,
            max_pending_upload_files: 20,
            min_free_disk_gb: 2.0,

            uploader_enabled: true,
            rclone_bin: "rclone".to_owned(),
            rclone_remote: "pikpak".to_owned(),
            rclone_backup_remotes: String::new(),
            rclone_remote_strategy: "failover".to_owned(),
            rclone_remote_base_dir: "Pornhub".to_owned(),
            rclone_xh_remote_base_dir: "xHamster".to_owned(),
            rclone_transfers: 1,
            rclone_checkers: 2,
            rclone_pikpak_upload_concurrency: 4,
            rclone_pikpak_chunk_size: "32Mi".to_owned(),
            rclone_drive_chunk_size: "64Mi".to_owned(),
            rclone_drive_stop_on_upload_limit: true,
            rclone_extra_flags: String::new(),
            rclone_checksum_mode: "auto".to_owned(),
            rclone_ignore_checksum: true,
            rclone_ignore_size: false,
            rclone_verify_download: false,
            rclone_tpslimit: 0,
            rclone_tpslimit_burst: 0,
            rclone_log_level: "ERROR".to_owned(),
            rclone_timeout_seconds: 1800,

            schedule_enabled: true,
            schedule_time: "04:00".to_owned(),
            update_target_concurrency: 2,
            update_scan_mode: "catch_up".to_owned(),
            notify_if_no_updates: false,

            serverchan_enabled: false,
            serverchan_send_key: String::new(),
            serverchan_api_url: "https://sctapi.ftqq.com".to_owned(),

            selectors: SelectorSettings::default(),
        }
    }
}

impl RuntimeSettings {
    /// Validate a JSON object (or full/partial settings document) into
    /// `RuntimeSettings`, applying Pydantic-style lax scalar coercion and range
    /// checks plus the Python model validators.
    pub fn from_json_value(value: &Value) -> Result<Self, String> {
        let Some(object) = value.as_object() else {
            return Err("配置必须是 JSON 对象".to_owned());
        };
        let mut settings = RuntimeSettings::default();

        macro_rules! string_field {
            ($name:literal, $field:ident) => {
                if let Some(value) = object.get($name) {
                    settings.$field = require_string(value, $name)?;
                }
            };
        }
        macro_rules! bool_field {
            ($name:literal, $field:ident) => {
                if let Some(value) = object.get($name) {
                    settings.$field = coerce_bool(value, $name)?;
                }
            };
        }
        macro_rules! int_field {
            ($name:literal, $field:ident, $min:expr, $max:expr) => {
                if let Some(value) = object.get($name) {
                    let parsed = coerce_i64(value, $name)?;
                    if parsed < $min || $max.is_some_and(|max| parsed > max) {
                        return Err(format!("{} 超出允许范围", $name));
                    }
                    settings.$field = parsed;
                }
            };
        }
        macro_rules! float_field {
            ($name:literal, $field:ident, $min:expr, $max:expr) => {
                if let Some(value) = object.get($name) {
                    let parsed = coerce_f64(value, $name)?;
                    if parsed < $min || $max.is_some_and(|max| parsed > max) {
                        return Err(format!("{} 超出允许范围", $name));
                    }
                    settings.$field = parsed;
                }
            };
        }
        macro_rules! literal_field {
            ($name:literal, $field:ident, [$($allowed:literal),+]) => {
                if let Some(value) = object.get($name) {
                    let parsed = require_string(value, $name)?;
                    if !matches!(parsed.as_str(), $($allowed)|+) {
                        return Err(format!("{} 取值无效", $name));
                    }
                    settings.$field = parsed;
                }
            };
        }

        string_field!("ph_username", ph_username);
        string_field!("ph_password", ph_password);
        string_field!("ph_logged_in_username", ph_logged_in_username);
        string_field!("ph_cookie", ph_cookie);
        string_field!("xh_username", xh_username);
        string_field!("xh_password", xh_password);
        string_field!("xh_cookie", xh_cookie);
        string_field!("xh_logged_in_username", xh_logged_in_username);
        string_field!("account_avatar_version", account_avatar_version);

        bool_field!("yescaptcha_enabled", yescaptcha_enabled);
        string_field!("yescaptcha_client_key", yescaptcha_client_key);
        string_field!("yescaptcha_ph_task_type", yescaptcha_ph_task_type);
        string_field!("yescaptcha_xh_task_type", yescaptcha_xh_task_type);
        float_field!(
            "yescaptcha_timeout_seconds",
            yescaptcha_timeout_seconds,
            30.0,
            Some(600.0)
        );

        string_field!("proxy_url", proxy_url);
        float_field!("request_timeout", request_timeout, 5.0, Some(180.0));
        int_field!(
            "max_retries_page_fetch",
            max_retries_page_fetch,
            0,
            Some(10)
        );
        float_field!("retry_delay_base", retry_delay_base, 0.0, Some(30.0));
        float_field!("retry_delay_max", retry_delay_max, 0.0, Some(120.0));
        float_field!("page_delay_min", page_delay_min, 0.0, Some(10.0));
        float_field!("page_delay_max", page_delay_max, 0.0, Some(20.0));

        int_field!(
            "max_concurrent_downloads",
            max_concurrent_downloads,
            1,
            Some(16)
        );
        int_field!(
            "max_concurrent_video_details",
            max_concurrent_video_details,
            1,
            Some(40)
        );
        int_field!(
            "max_concurrent_list_pages",
            max_concurrent_list_pages,
            1,
            Some(20)
        );
        int_field!("download_attempts", download_attempts, 1, Some(10));
        int_field!("min_file_size_bytes", min_file_size_bytes, 1, None::<i64>);
        string_field!("preferred_quality", preferred_quality);
        literal_field!("xh_preferred_codec", xh_preferred_codec, ["h264", "av1"]);
        int_field!("upload_batch_size", upload_batch_size, 1, Some(100));
        int_field!("upload_workers", upload_workers, 1, Some(8));
        int_field!(
            "max_pending_upload_files",
            max_pending_upload_files,
            1,
            Some(200)
        );
        float_field!("min_free_disk_gb", min_free_disk_gb, 0.0, Some(500.0));

        bool_field!("uploader_enabled", uploader_enabled);
        string_field!("rclone_bin", rclone_bin);
        string_field!("rclone_remote", rclone_remote);
        string_field!("rclone_backup_remotes", rclone_backup_remotes);
        literal_field!(
            "rclone_remote_strategy",
            rclone_remote_strategy,
            ["failover", "round_robin"]
        );
        string_field!("rclone_remote_base_dir", rclone_remote_base_dir);
        string_field!("rclone_xh_remote_base_dir", rclone_xh_remote_base_dir);
        int_field!("rclone_transfers", rclone_transfers, 1, Some(16));
        int_field!("rclone_checkers", rclone_checkers, 1, Some(32));
        int_field!(
            "rclone_pikpak_upload_concurrency",
            rclone_pikpak_upload_concurrency,
            1,
            Some(32)
        );
        string_field!("rclone_pikpak_chunk_size", rclone_pikpak_chunk_size);
        string_field!("rclone_drive_chunk_size", rclone_drive_chunk_size);
        bool_field!(
            "rclone_drive_stop_on_upload_limit",
            rclone_drive_stop_on_upload_limit
        );
        string_field!("rclone_extra_flags", rclone_extra_flags);
        literal_field!(
            "rclone_checksum_mode",
            rclone_checksum_mode,
            ["auto", "always", "ignore"]
        );
        bool_field!("rclone_ignore_checksum", rclone_ignore_checksum);
        bool_field!("rclone_ignore_size", rclone_ignore_size);
        bool_field!("rclone_verify_download", rclone_verify_download);
        int_field!("rclone_tpslimit", rclone_tpslimit, 0, Some(100));
        int_field!("rclone_tpslimit_burst", rclone_tpslimit_burst, 0, Some(100));
        string_field!("rclone_log_level", rclone_log_level);
        int_field!(
            "rclone_timeout_seconds",
            rclone_timeout_seconds,
            30,
            Some(86400)
        );

        bool_field!("schedule_enabled", schedule_enabled);
        string_field!("schedule_time", schedule_time);
        int_field!(
            "update_target_concurrency",
            update_target_concurrency,
            1,
            Some(16)
        );
        literal_field!("update_scan_mode", update_scan_mode, ["catch_up", "full"]);
        bool_field!("notify_if_no_updates", notify_if_no_updates);

        bool_field!("serverchan_enabled", serverchan_enabled);
        string_field!("serverchan_send_key", serverchan_send_key);
        string_field!("serverchan_api_url", serverchan_api_url);

        if let Some(value) = object.get("selectors") {
            settings.selectors = parse_selectors(value)?;
        }

        if settings.page_delay_min > settings.page_delay_max {
            return Err(
                "列表翻页最小间隔（page_delay_min）不能大于最大间隔（page_delay_max）".to_owned(),
            );
        }
        if settings.retry_delay_base > settings.retry_delay_max {
            return Err(
                "重试基础退避（retry_delay_base）不能大于最大退避（retry_delay_max）".to_owned(),
            );
        }
        let raw_time = settings.schedule_time.trim().to_owned();
        let parsed_time = parse_hhmm(&raw_time);
        if parsed_time.is_none() && (!raw_time.is_empty() || settings.schedule_enabled) {
            return Err("定时追更时间必须使用有效的 HH:MM 格式，启用时不能为空".to_owned());
        }
        settings.schedule_time = match parsed_time {
            Some((hour, minute)) => format!("{hour:02}:{minute:02}"),
            None => String::new(),
        };
        Ok(settings)
    }

    pub fn normalized_proxy(&self) -> Option<String> {
        let value = self.proxy_url.trim();
        if value.is_empty() {
            None
        } else {
            Some(value.to_owned())
        }
    }

    /// Return deduplicated ordered remote names: `[primary, *backups]`.
    pub fn rclone_remote_chain(&self) -> Vec<String> {
        let mut raw_items: Vec<String> = Vec::new();
        let primary = self.rclone_remote.trim().trim_end_matches(':');
        if !primary.is_empty() {
            raw_items.push(primary.to_owned());
        }
        let raw_backups = self.rclone_backup_remotes.replace(['，', '\n', ';'], ",");
        for part in raw_backups.split(',') {
            let name = part.trim().trim_end_matches(':');
            if !name.is_empty() {
                raw_items.push(name.to_owned());
            }
        }
        let mut seen = HashSet::new();
        let mut chain = Vec::new();
        for item in raw_items {
            let key = item.to_lowercase();
            if seen.insert(key) {
                chain.push(item);
            }
        }
        chain
    }

    pub fn to_redacted_dict(&self) -> Value {
        let mut data = serde_json::to_value(self).unwrap_or_else(|_| Value::Object(Map::new()));
        let mut fields: HashSet<&str> = SENSITIVE_RUNTIME_FIELDS.iter().copied().collect();
        if self.proxy_url.contains('@') {
            fields.insert("proxy_url");
        }
        let flags = &self.rclone_extra_flags;
        if flags.contains('@')
            || flags.contains('?')
            || SECRET_FLAGS_RE.is_match(flags)
            || EXTRA_FLAG_SECRET_RE.is_match(flags)
        {
            fields.insert("rclone_extra_flags");
        }
        if self.serverchan_api_url.contains('@') || self.serverchan_api_url.contains('?') {
            fields.insert("serverchan_api_url");
        }
        if let Some(object) = data.as_object_mut() {
            for field in fields {
                let should_redact = object.get(field).map(value_truthy).unwrap_or(false);
                if should_redact {
                    object.insert(
                        field.to_owned(),
                        Value::String(REDACTED_PLACEHOLDER.to_owned()),
                    );
                }
            }
            object.insert(
                "has_cookie".to_owned(),
                Value::Bool(!self.ph_cookie.trim().is_empty()),
            );
            object.insert(
                "has_xh_cookie".to_owned(),
                Value::Bool(!self.xh_cookie.trim().is_empty()),
            );
        }
        data
    }

    /// Secret substrings that must be stripped from diagnostic logs.
    pub fn diagnostic_secrets(&self) -> Vec<String> {
        let mut values: HashSet<String> = HashSet::new();
        for value in [
            &self.ph_password,
            &self.xh_password,
            &self.serverchan_send_key,
            &self.yescaptcha_client_key,
        ] {
            let val = value.trim();
            if val.chars().count() >= 4 {
                values.insert(val.to_owned());
            }
        }
        for cookie in [&self.ph_cookie, &self.xh_cookie] {
            let raw_cookie = cookie.trim();
            if raw_cookie.chars().count() >= 8 {
                values.insert(raw_cookie.to_owned());
            }
            for pair in raw_cookie.split(';') {
                let Some((name, raw_val)) = pair.split_once('=') else {
                    continue;
                };
                let val = raw_val.trim().trim_matches('"');
                if is_redactable_cookie_value(name.trim(), val) {
                    values.insert(val.to_owned());
                }
            }
        }
        let mut urls: Vec<String> = vec![self.proxy_url.clone(), self.serverchan_api_url.clone()];
        urls.extend(
            EXTRA_FLAG_URL_RE
                .find_iter(&self.rclone_extra_flags)
                .map(|m| m.as_str().to_owned()),
        );
        for url in urls {
            let Ok(parsed) = urlsplit(&url) else {
                continue;
            };
            if let Some(password) = parsed.raw_password()
                && !password.is_empty()
            {
                for candidate in [password.to_owned(), unquote(password)] {
                    if candidate.chars().count() >= 4 {
                        values.insert(candidate);
                    }
                }
            }
            for (_, value) in parse_qsl(&parsed.query) {
                if value.chars().count() >= 4 {
                    values.insert(value);
                }
            }
            for pair in parsed.query.split('&') {
                let raw_value = pair.split_once('=').map(|(_, v)| v).unwrap_or("");
                if raw_value.chars().count() >= 4 {
                    values.insert(raw_value.to_owned());
                }
            }
        }
        for caps in EXTRA_FLAG_SECRET_RE.captures_iter(&self.rclone_extra_flags) {
            if let Some(secret) = caps.get(1) {
                let raw = secret.as_str();
                if raw.chars().count() >= 4 {
                    values.insert(raw.to_owned());
                }
                let decoded = unquote(raw);
                if decoded.chars().count() >= 4 {
                    values.insert(decoded);
                }
            }
        }
        let mut result: Vec<String> = values.into_iter().filter(|v| !v.is_empty()).collect();
        result.sort_by(|a, b| {
            b.chars()
                .count()
                .cmp(&a.chars().count())
                .then_with(|| a.cmp(b))
        });
        result
    }

    pub fn redact_diagnostic(&self, text: &str) -> String {
        redact_diagnostic(text, &self.diagnostic_secrets())
    }

    /// Apply the documented read-only migrations for legacy persisted values:
    /// an invalid schedule time disables scheduling, and inverted delay ranges
    /// clamp the minimum/base value to the maximum.
    pub fn normalize_legacy_object(data: &mut Map<String, Value>) {
        if data.contains_key("schedule_time") {
            let raw_time = match data.get("schedule_time") {
                Some(Value::String(text)) => text.clone(),
                Some(Value::Bool(true)) => "True".to_owned(),
                Some(Value::Number(number)) => number.to_string(),
                _ => String::new(),
            };
            if parse_hhmm(&raw_time).is_none() {
                data.insert("schedule_enabled".to_owned(), Value::Bool(false));
                data.insert("schedule_time".to_owned(), Value::String(String::new()));
            }
        }
        if data.contains_key("page_delay_min")
            && data.contains_key("page_delay_max")
            && let (Some(min), Some(max)) = (
                data.get("page_delay_min").and_then(settings_number),
                data.get("page_delay_max").and_then(settings_number),
            )
            && min > max
        {
            data.insert("page_delay_min".to_owned(), Value::from(max));
        }
        if data.contains_key("retry_delay_base")
            && data.contains_key("retry_delay_max")
            && let (Some(base), Some(max)) = (
                data.get("retry_delay_base").and_then(settings_number),
                data.get("retry_delay_max").and_then(settings_number),
            )
            && base > max
        {
            data.insert("retry_delay_base".to_owned(), Value::from(max));
        }
    }

    /// Merge a JSON settings patch, preserving masked secret placeholders and
    /// applying the same validation and ServerChan host-change rules as Python.
    pub fn merge_update(&self, patch: &Map<String, Value>) -> Result<RuntimeSettings, String> {
        let mut current = match serde_json::to_value(self) {
            Ok(Value::Object(object)) => object,
            _ => Map::new(),
        };
        apply_settings_patch(&mut current, patch, false);
        let mut updated = RuntimeSettings::from_json_value(&Value::Object(current))?;
        validate_serverchan_patch(patch, &self.serverchan_api_url, &mut updated)?;
        Ok(updated)
    }

    /// Merge a patch into a persisted raw JSON object that failed normal
    /// validation. The caller must only persist the result after this returns
    /// `Ok`; on error the stored row must remain untouched.
    pub fn merge_update_from_raw(
        raw: &Value,
        patch: &Map<String, Value>,
        rclone_bin: &str,
    ) -> Result<RuntimeSettings, String> {
        let Some(object) = raw.as_object() else {
            return Err("当前配置不是 JSON 对象，无法安全合并更新".to_owned());
        };
        let mut current = object.clone();
        Self::normalize_legacy_object(&mut current);
        let old_url = current
            .get("serverchan_api_url")
            .and_then(Value::as_str)
            .map(str::to_owned)
            .unwrap_or_else(|| RuntimeSettings::default().serverchan_api_url);
        apply_settings_patch(&mut current, patch, true);
        current.insert(
            "rclone_bin".to_owned(),
            Value::String(rclone_bin.to_owned()),
        );
        let mut updated = RuntimeSettings::from_json_value(&Value::Object(current))?;
        updated.rclone_bin = rclone_bin.to_owned();
        validate_serverchan_patch(patch, &old_url, &mut updated)?;
        Ok(updated)
    }

    /// Best-effort read-only decode of an invalid persisted object. Invalid
    /// fields fall back to their defaults and are never written back.
    pub fn salvage_from_raw(raw: &Value, rclone_bin: &str) -> RuntimeSettings {
        let default_with_bin = || RuntimeSettings {
            rclone_bin: rclone_bin.to_owned(),
            ..RuntimeSettings::default()
        };
        let Some(object) = raw.as_object() else {
            return default_with_bin();
        };
        let mut current = object.clone();
        Self::normalize_legacy_object(&mut current);
        current.insert(
            "rclone_bin".to_owned(),
            Value::String(rclone_bin.to_owned()),
        );
        let mut fields: Vec<String> = settings_known_fields().iter().cloned().collect();
        fields.sort_by(|left, right| right.len().cmp(&left.len()).then_with(|| left.cmp(right)));
        loop {
            match Self::from_json_value(&Value::Object(current.clone())) {
                Ok(mut settings) => {
                    settings.rclone_bin = rclone_bin.to_owned();
                    return settings;
                }
                Err(message) => {
                    let Some(field) = fields.iter().find(|field| {
                        message.contains(field.as_str()) && current.contains_key(*field)
                    }) else {
                        break;
                    };
                    current.remove(field.as_str());
                }
            }
        }
        default_with_bin()
    }
}

fn settings_number(value: &Value) -> Option<f64> {
    match value {
        Value::Number(number) => number.as_f64(),
        Value::String(text) => text.trim().parse::<f64>().ok(),
        Value::Bool(value) => Some(if *value { 1.0 } else { 0.0 }),
        _ => None,
    }
}

fn settings_known_fields() -> &'static HashSet<String> {
    static FIELDS: LazyLock<HashSet<String>> =
        LazyLock::new(|| match serde_json::to_value(RuntimeSettings::default()) {
            Ok(Value::Object(object)) => object.keys().cloned().collect(),
            _ => HashSet::new(),
        });
    &FIELDS
}

fn apply_settings_patch(
    current: &mut Map<String, Value>,
    patch: &Map<String, Value>,
    allow_missing_known: bool,
) {
    let known = settings_known_fields();
    for (key, value) in patch {
        if key == "rclone_bin" {
            continue;
        }
        if !current.contains_key(key) && !(allow_missing_known && known.contains(key)) {
            continue;
        }
        let redactable = SENSITIVE_RUNTIME_FIELDS.contains(&key.as_str())
            || matches!(
                key.as_str(),
                "proxy_url" | "rclone_extra_flags" | "serverchan_api_url"
            );
        if redactable && value.as_str() == Some(REDACTED_PLACEHOLDER) {
            continue;
        }
        if key == "selectors" && value.is_object() {
            let mut merged = current
                .get("selectors")
                .and_then(Value::as_object)
                .cloned()
                .unwrap_or_default();
            if let Some(updates) = value.as_object() {
                for (name, item) in updates {
                    merged.insert(name.clone(), item.clone());
                }
            }
            current.insert("selectors".to_owned(), Value::Object(merged));
        } else {
            current.insert(key.clone(), value.clone());
        }
    }
}

fn validate_serverchan_patch(
    patch: &Map<String, Value>,
    old_url: &str,
    updated: &mut RuntimeSettings,
) -> Result<(), String> {
    let Some(patch_url) = patch.get("serverchan_api_url") else {
        return Ok(());
    };
    if patch_url.as_str() == Some(REDACTED_PLACEHOLDER) {
        return Ok(());
    }
    updated.serverchan_api_url = normalize_serverchan_api_url(&updated.serverchan_api_url)?;
    let old_host = urlsplit(old_url).ok().and_then(|parsed| parsed.hostname());
    let new_host = urlsplit(&updated.serverchan_api_url)
        .ok()
        .and_then(|parsed| parsed.hostname());
    let new_key = patch.get("serverchan_send_key");
    let new_key_requires_replacement = match new_key {
        Some(Value::String(key)) => {
            let trimmed = key.trim();
            trimmed.is_empty() || trimmed == REDACTED_PLACEHOLDER
        }
        _ => true,
    };
    if new_host != old_host
        && !updated.serverchan_send_key.trim().is_empty()
        && new_key_requires_replacement
    {
        return Err("修改 ServerChan 主机时请重新填写 SendKey，或清空原 SendKey".to_owned());
    }
    Ok(())
}

fn is_redactable_cookie_value(name: &str, value: &str) -> bool {
    let len = value.chars().count();
    if len < 8 {
        return false;
    }
    if BENIGN_COOKIE_VALUES.contains(&value.to_lowercase().as_str()) {
        return false;
    }
    if NON_SECRET_COOKIE_VALUE_RE.is_match(value) && len < 16 {
        return false;
    }
    len >= 12 || AUTH_COOKIE_NAME_RE.is_match(name)
}

fn value_truthy(value: &Value) -> bool {
    match value {
        Value::Null => false,
        Value::Bool(b) => *b,
        Value::Number(n) => n.as_f64().map(|v| v != 0.0).unwrap_or(false),
        Value::String(s) => !s.is_empty(),
        Value::Array(a) => !a.is_empty(),
        Value::Object(o) => !o.is_empty(),
    }
}

fn require_string(value: &Value, field: &str) -> Result<String, String> {
    match value {
        Value::String(s) => Ok(s.clone()),
        _ => Err(format!("{field} 必须是字符串")),
    }
}

fn coerce_bool(value: &Value, field: &str) -> Result<bool, String> {
    match value {
        Value::Bool(b) => Ok(*b),
        Value::Number(n) => match n.as_i64() {
            Some(0) => Ok(false),
            Some(1) => Ok(true),
            _ => Err(format!("{field} 必须是布尔值")),
        },
        Value::String(s) => match s.trim().to_ascii_lowercase().as_str() {
            "1" | "on" | "t" | "true" | "y" | "yes" => Ok(true),
            "0" | "off" | "f" | "false" | "n" | "no" => Ok(false),
            _ => Err(format!("{field} 必须是布尔值")),
        },
        _ => Err(format!("{field} 必须是布尔值")),
    }
}

fn coerce_i64(value: &Value, field: &str) -> Result<i64, String> {
    match value {
        Value::Number(n) => {
            if let Some(v) = n.as_i64() {
                Ok(v)
            } else if let Some(v) = n.as_f64()
                && v.is_finite()
                && v.fract() == 0.0
                && v >= i64::MIN as f64
                && v <= i64::MAX as f64
            {
                Ok(v as i64)
            } else {
                Err(format!("{field} 必须是整数"))
            }
        }
        Value::String(s) => s
            .trim()
            .parse::<i64>()
            .map_err(|_| format!("{field} 必须是整数")),
        _ => Err(format!("{field} 必须是整数")),
    }
}

fn coerce_f64(value: &Value, field: &str) -> Result<f64, String> {
    let parsed = match value {
        Value::Number(n) => n.as_f64().ok_or_else(|| format!("{field} 必须是数字"))?,
        Value::String(s) => s
            .trim()
            .parse::<f64>()
            .map_err(|_| format!("{field} 必须是数字"))?,
        _ => return Err(format!("{field} 必须是数字")),
    };
    if !parsed.is_finite() {
        return Err(format!("{field} 必须是数字"));
    }
    Ok(parsed)
}

fn parse_selectors(value: &Value) -> Result<SelectorSettings, String> {
    let Some(object) = value.as_object() else {
        return Err("selectors 必须是对象".to_owned());
    };
    let mut selectors = SelectorSettings::default();
    macro_rules! selector_field {
        ($name:literal, $field:ident) => {
            if let Some(value) = object.get($name) {
                selectors.$field = require_string(value, concat!("selectors.", $name))?;
            }
        };
    }
    selector_field!("list_page_main_containers", list_page_main_containers);
    selector_field!("list_page_li_in_container", list_page_li_in_container);
    selector_field!("list_page_li_fallback", list_page_li_fallback);
    selector_field!(
        "list_page_video_link_tag_primary",
        list_page_video_link_tag_primary
    );
    selector_field!(
        "list_page_video_link_tag_fallback_href",
        list_page_video_link_tag_fallback_href
    );
    selector_field!(
        "list_page_video_image_for_title",
        list_page_video_image_for_title
    );
    selector_field!(
        "list_page_video_span_div_for_title",
        list_page_video_span_div_for_title
    );
    selector_field!("detail_page_h1_titles", detail_page_h1_titles);
    selector_field!("detail_page_og_title_meta", detail_page_og_title_meta);
    selector_field!("detail_page_title_tag", detail_page_title_tag);
    selector_field!(
        "detail_page_uploader_container",
        detail_page_uploader_container
    );
    selector_field!(
        "detail_page_uploader_link_in_container",
        detail_page_uploader_link_in_container
    );
    selector_field!("subs_page_main_container", subs_page_main_container);
    selector_field!(
        "subs_page_user_link_in_container",
        subs_page_user_link_in_container
    );
    selector_field!(
        "pornstar_page_video_container_check",
        pornstar_page_video_container_check
    );
    Ok(selectors)
}

fn lookup_bool<F>(lookup: &F, key: &str, default: bool) -> bool
where
    F: Fn(&str) -> Option<String>,
{
    match lookup(key).map(|value| value.trim().to_ascii_lowercase()) {
        None => default,
        Some(value) => match value.as_str() {
            "1" | "true" | "t" | "yes" | "y" | "on" => true,
            "0" | "false" | "f" | "no" | "n" | "off" | "" => false,
            _ => default,
        },
    }
}

/// Prefer the repository's root `data/` directory when running from source.
pub fn default_data_dir() -> PathBuf {
    match find_source_root() {
        Some(root) => root.join("data"),
        None => PathBuf::from("./data"),
    }
}

/// Load the root `.env` first, allowing a local `.env` to override it.
fn default_env_files() -> Vec<PathBuf> {
    match find_source_root() {
        Some(root) => vec![root.join(".env"), PathBuf::from(".env")],
        None => vec![PathBuf::from(".env")],
    }
}

fn find_source_root() -> Option<PathBuf> {
    let mut dir = std::env::current_dir().ok()?;
    loop {
        if dir.join("docker-compose.yml").is_file()
            && (dir.join("backend").is_dir() || dir.join("backend-rs").is_dir())
        {
            return Some(dir);
        }
        if !dir.pop() {
            return None;
        }
    }
}

fn load_env_files() -> HashMap<String, String> {
    let mut values = HashMap::new();
    for path in default_env_files() {
        if let Ok(content) = std::fs::read_to_string(path) {
            for (key, value) in parse_dotenv(&content) {
                values.insert(key, value);
            }
        }
    }
    values
}

fn parse_dotenv(content: &str) -> Vec<(String, String)> {
    let mut entries = Vec::new();
    for raw_line in content.lines() {
        let line = raw_line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let line = line
            .strip_prefix("export ")
            .map(str::trim_start)
            .unwrap_or(line);
        let Some((key, raw_value)) = line.split_once('=') else {
            continue;
        };
        let key = key.trim();
        if key.is_empty() {
            continue;
        }
        let value = parse_dotenv_value(raw_value.trim());
        entries.push((key.to_owned(), value));
    }
    entries
}

fn parse_dotenv_value(raw: &str) -> String {
    if raw.len() >= 2 {
        if let Some(inner) = raw.strip_prefix('"').and_then(|s| s.strip_suffix('"')) {
            return unescape_double_quoted(inner);
        }
        if let Some(inner) = raw.strip_prefix('\'').and_then(|s| s.strip_suffix('\'')) {
            return inner.to_owned();
        }
    }
    raw.to_owned()
}

fn unescape_double_quoted(input: &str) -> String {
    let mut output = String::with_capacity(input.len());
    let mut chars = input.chars();
    while let Some(ch) = chars.next() {
        if ch != '\\' {
            output.push(ch);
            continue;
        }
        match chars.next() {
            Some('n') => output.push('\n'),
            Some('r') => output.push('\r'),
            Some('t') => output.push('\t'),
            Some('"') => output.push('"'),
            Some('\\') => output.push('\\'),
            Some(other) => {
                output.push('\\');
                output.push(other);
            }
            None => output.push('\\'),
        }
    }
    output
}

fn home_dir() -> Option<PathBuf> {
    std::env::var_os("HOME")
        .filter(|value| !value.is_empty())
        .or_else(|| std::env::var_os("USERPROFILE").filter(|value| !value.is_empty()))
        .map(PathBuf::from)
}

fn expand_tilde(path: &Path) -> PathBuf {
    let Some(raw) = path.to_str() else {
        return path.to_path_buf();
    };
    if raw == "~" {
        return home_dir().unwrap_or_else(|| path.to_path_buf());
    }
    if let Some(rest) = raw.strip_prefix("~/")
        && let Some(home) = home_dir()
    {
        return home.join(rest);
    }
    path.to_path_buf()
}

fn normalize_path(path: PathBuf) -> PathBuf {
    let mut normalized = PathBuf::new();
    for component in path.components() {
        match component {
            Component::CurDir => {}
            Component::ParentDir => {
                if !normalized.pop() && !normalized.has_root() {
                    normalized.push("..");
                }
            }
            other => normalized.push(other.as_os_str()),
        }
    }
    normalized
}

#[cfg(test)]
mod tests {
    use super::*;

    fn settings_from(pairs: &[(&str, &str)]) -> EnvSettings {
        let map: HashMap<String, String> = pairs
            .iter()
            .map(|(key, value)| ((*key).to_owned(), (*value).to_owned()))
            .collect();
        EnvSettings::from_lookup(|key| map.get(key).cloned())
    }

    #[test]
    fn from_lookup_reads_all_phdl_variables() {
        let settings = settings_from(&[
            ("PHDL_DATA_DIR", "/srv/phdl-data"),
            ("PHDL_ADMIN_PASSWORD", "strong-password"),
            ("PHDL_ALLOW_INSECURE_DEFAULT_PASSWORD", "true"),
            ("PHDL_RCLONE_BIN", "/usr/local/bin/rclone"),
            ("PHDL_SECRET_KEY", "secret-value"),
            ("PHDL_HOST", "127.0.0.1"),
            ("PHDL_PORT", "9001"),
            ("PHDL_COOKIE_SECURE", "yes"),
            (
                "PHDL_ALLOWED_ORIGINS",
                "https://a.example, https://b.example/, ,",
            ),
            ("PHDL_TRUSTED_PROXIES", "127.0.0.1/32, none"),
            ("PHDL_ENABLE_DOCS", "1"),
            ("PHDL_SESSION_TTL_HOURS", "72"),
            ("PHDL_UPLOAD_BUFFER_BUDGET_MB", "512"),
        ]);

        assert_eq!(settings.data_dir, PathBuf::from("/srv/phdl-data"));
        assert_eq!(settings.admin_password, "strong-password");
        assert!(settings.allow_insecure_default_password);
        assert_eq!(settings.rclone_bin, "/usr/local/bin/rclone");
        assert_eq!(settings.secret_key, "secret-value");
        assert_eq!(settings.host, "127.0.0.1");
        assert_eq!(settings.port, 9001);
        assert!(settings.cookie_secure);
        assert_eq!(
            settings.parsed_allowed_origins(),
            vec![
                "https://a.example".to_owned(),
                "https://b.example".to_owned()
            ]
        );
        assert_eq!(settings.trusted_proxies, "127.0.0.1/32, none");
        assert!(settings.enable_docs);
        assert_eq!(settings.session_ttl_hours, 72);
        assert_eq!(settings.upload_buffer_budget_mb, "512");
        assert_eq!(
            settings.downloads_dir(),
            PathBuf::from("/srv/phdl-data/downloads")
        );
        assert_eq!(settings.temp_dir(), PathBuf::from("/srv/phdl-data/temp"));
        assert_eq!(settings.logs_dir(), PathBuf::from("/srv/phdl-data/logs"));
        assert_eq!(settings.db_path(), PathBuf::from("/srv/phdl-data/phdl.db"));
    }

    #[test]
    fn defaults_match_python_config() {
        let settings = EnvSettings::from_lookup(|_| None);
        assert_eq!(settings.admin_password, "");
        assert!(!settings.allow_insecure_default_password);
        assert_eq!(settings.rclone_bin, "rclone");
        assert_eq!(settings.secret_key, "");
        assert_eq!(settings.host, "0.0.0.0");
        assert_eq!(settings.port, 8000);
        assert!(!settings.cookie_secure);
        assert_eq!(settings.allowed_origins, "");
        assert_eq!(settings.trusted_proxies, "");
        assert!(!settings.enable_docs);
        assert_eq!(settings.session_ttl_hours, 168);
        assert_eq!(settings.upload_buffer_budget_mb, "");
    }

    #[test]
    fn startup_guard_rejects_empty_and_default_passwords() {
        for password in ["", "   ", "admin", "admin\n", "change-me-strong-password"] {
            let error = validate_admin_password(password, false)
                .expect_err("insecure password must be rejected");
            assert_eq!(error, ConfigError::InsecureAdminPassword);
            assert!(error.to_string().contains("PHDL_ADMIN_PASSWORD"));
        }
        assert!(validate_admin_password("a-strong-password", false).is_ok());
        assert!(validate_admin_password("", true).is_ok());
        assert!(validate_admin_password("admin", true).is_ok());
        assert!(validate_admin_password("change-me-strong-password", true).is_ok());
    }

    #[test]
    fn validate_startup_respects_allow_override() {
        let insecure = settings_from(&[("PHDL_ADMIN_PASSWORD", "admin")]);
        assert_eq!(
            insecure.validate_startup(),
            Err(ConfigError::InsecureAdminPassword)
        );
        let allowed = settings_from(&[
            ("PHDL_ADMIN_PASSWORD", "admin"),
            ("PHDL_ALLOW_INSECURE_DEFAULT_PASSWORD", "true"),
        ]);
        assert!(allowed.validate_startup().is_ok());
        let strong = settings_from(&[("PHDL_ADMIN_PASSWORD", "correct horse battery staple")]);
        assert!(strong.validate_startup().is_ok());
    }

    #[test]
    fn dotenv_parser_handles_quotes_export_and_comments() {
        let parsed = parse_dotenv(
            r#"
# comment
PHDL_ADMIN_PASSWORD = "pa ss\nword"
export PHDL_HOST='127.0.0.1'
PHDL_PORT=9000
INVALID_LINE
"#,
        );
        let map: HashMap<String, String> = parsed.into_iter().collect();
        assert_eq!(
            map.get("PHDL_ADMIN_PASSWORD").map(String::as_str),
            Some("pa ss\nword")
        );
        assert_eq!(map.get("PHDL_HOST").map(String::as_str), Some("127.0.0.1"));
        assert_eq!(map.get("PHDL_PORT").map(String::as_str), Some("9000"));
        assert_eq!(map.len(), 3);
    }
}
