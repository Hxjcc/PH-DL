//! xHamster URL detection, viewkey extraction, and canonical URL builders.

use std::sync::LazyLock;

use regex::Regex;

use crate::parsers::urls::{is_site_url, is_xhamster_host};
use crate::parsers::util::{quote, url_path, urljoin};

pub const XH_ORIGIN: &str = "https://xhamster.com";

static LEGACY_VIDEO_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"\Avideo-([0-9]+)\z").expect("legacy video regex"));

pub fn is_xhamster_url(url: Option<&str>) -> bool {
    is_site_url(url.unwrap_or("").trim(), "xhamster", true)
}

pub fn detect_site_from_url(url: Option<&str>) -> &'static str {
    if is_xhamster_url(url) {
        "xhamster"
    } else {
        "pornhub"
    }
}

/// Extract canonical xHamster video identifier (e.g. `xhOwQIZ` or legacy
/// `xh_12345678`).
pub fn extract_xhamster_viewkey(url: Option<&str>) -> Option<String> {
    let raw = url.unwrap_or("").trim();
    if raw.is_empty() || !is_xhamster_url(Some(raw)) {
        return None;
    }
    let parsed = url::Url::parse(raw).ok()?;
    let parts: Vec<String> = parsed
        .path()
        .trim_matches('/')
        .split('/')
        .filter(|part| !part.is_empty())
        .map(str::to_owned)
        .collect();
    if parts.len() < 2 {
        return None;
    }
    let head = parts[0].to_lowercase();
    if matches!(head.as_str(), "videos" | "movies" | "shorts") {
        let slug = parts[1].trim();
        if let Some(caps) = LEGACY_VIDEO_RE.captures(slug) {
            return Some(format!("xh_{}", &caps[1]));
        }
        let hash_re = Regex::new(r"(?:^|-)(xh[A-Za-z0-9]{4,})$").ok()?;
        if let Some(caps) = hash_re.captures(slug) {
            return Some(caps[1].to_owned());
        }
        let num_re = Regex::new(r"(?:^|-)(\d{4,})$").ok()?;
        if let Some(caps) = num_re.captures(slug) {
            return Some(format!("xh_{}", &caps[1]));
        }
        return None;
    }
    if head == "embed" {
        let slug = parts[1].trim();
        if Regex::new(r"\Axh[A-Za-z0-9]{4,}\z").ok()?.is_match(slug) {
            return Some(slug.to_owned());
        }
        if Regex::new(r"\A\d{4,}\z").ok()?.is_match(slug) {
            return Some(format!("xh_{slug}"));
        }
    }
    None
}

pub fn build_xhamster_video_page_url(viewkey: &str) -> String {
    let slug = if let Some(caps) = LEGACY_VIDEO_RE.captures(viewkey).or_else(|| {
        LazyLock::new(|| Regex::new(r"\Axh_([0-9]+)\z").expect("legacy viewkey regex"))
            .captures(viewkey)
    }) {
        format!("video-{}", &caps[1])
    } else {
        quote(viewkey, "")
    };
    format!("{XH_ORIGIN}/videos/{slug}")
}

pub fn build_xhamster_short_page_url(viewkey: &str) -> String {
    let legacy = LazyLock::new(|| Regex::new(r"\Axh_([0-9]+)\z").expect("legacy viewkey regex"));
    if legacy.is_match(viewkey) {
        return build_xhamster_video_page_url(viewkey);
    }
    let slug = quote(viewkey.trim(), "");
    format!("{XH_ORIGIN}/shorts/{slug}")
}

pub fn is_xhamster_short_url(url: Option<&str>) -> bool {
    let raw = url.unwrap_or("").trim();
    if raw.is_empty() || !is_xhamster_url(Some(raw)) {
        return false;
    }
    let Ok(parsed) = url::Url::parse(raw) else {
        return false;
    };
    let parts: Vec<&str> = parsed
        .path()
        .trim_matches('/')
        .split('/')
        .filter(|part| !part.is_empty())
        .collect();
    parts.len() >= 2
        && parts[0].eq_ignore_ascii_case("shorts")
        && extract_xhamster_viewkey(Some(raw)).is_some()
}

/// Return true for a creator/pornstar/channel/user `/shorts` listing URL.
pub fn is_xhamster_shorts_list_url(url: Option<&str>) -> bool {
    let raw = url.unwrap_or("").trim();
    if raw.is_empty() || !is_xhamster_url(Some(raw)) {
        return false;
    }
    let Ok(parsed) = url::Url::parse(raw) else {
        return false;
    };
    let parts: Vec<&str> = parsed
        .path()
        .trim_matches('/')
        .split('/')
        .filter(|part| !part.is_empty())
        .collect();
    if parts.len() < 3 {
        return false;
    }
    let head = parts[0].to_lowercase();
    if !matches!(
        head.as_str(),
        "creators" | "pornstars" | "channels" | "users"
    ) {
        return false;
    }
    if head == "users" && parts.len() >= 4 && parts[1].eq_ignore_ascii_case("profiles") {
        return parts[3].eq_ignore_ascii_case("shorts");
    }
    parts[2].eq_ignore_ascii_case("shorts")
}

pub fn is_xhamster_video_url(url: Option<&str>) -> bool {
    extract_xhamster_viewkey(url).is_some()
}

pub fn build_xhamster_list_url(username: Option<&str>, target_type: &str, page: i64) -> String {
    let target_type = {
        let trimmed = target_type.trim();
        if trimmed.is_empty() {
            "creator"
        } else {
            trimmed
        }
    }
    .to_lowercase();
    let page = page.max(1);
    if target_type == "favorites" {
        return if page == 1 {
            format!("{XH_ORIGIN}/my/favorites/videos")
        } else {
            format!("{XH_ORIGIN}/my/favorites/videos?page={page}")
        };
    }
    let quoted = quote(username.unwrap_or("").trim(), "");
    if matches!(target_type.as_str(), "user" | "users") {
        return if page == 1 {
            format!("{XH_ORIGIN}/users/{quoted}/videos")
        } else {
            format!("{XH_ORIGIN}/users/{quoted}/videos/{page}")
        };
    }
    if target_type == "pornstar" {
        return if page == 1 {
            format!("{XH_ORIGIN}/pornstars/{quoted}/newest")
        } else {
            format!("{XH_ORIGIN}/pornstars/{quoted}/newest/{page}")
        };
    }
    if target_type == "channel" {
        return if page == 1 {
            format!("{XH_ORIGIN}/channels/{quoted}/newest")
        } else {
            format!("{XH_ORIGIN}/channels/{quoted}/newest/{page}")
        };
    }
    if page == 1 {
        format!("{XH_ORIGIN}/creators/{quoted}/newest")
    } else {
        format!("{XH_ORIGIN}/creators/{quoted}/newest/{page}")
    }
}

pub fn build_xhamster_shorts_list_url(
    username: Option<&str>,
    target_type: &str,
    page: i64,
) -> String {
    let target_type = {
        let trimmed = target_type.trim();
        if trimmed.is_empty() {
            "creator"
        } else {
            trimmed
        }
    }
    .to_lowercase();
    if target_type == "favorites" {
        return String::new();
    }
    let raw = username.unwrap_or("").trim();
    if raw.is_empty() || raw == "_currentUser_" {
        return String::new();
    }
    let page = page.max(1);
    let quoted = quote(raw, "");
    let base = if matches!(target_type.as_str(), "user" | "users") {
        format!("{XH_ORIGIN}/users/{quoted}/shorts")
    } else if target_type == "pornstar" {
        format!("{XH_ORIGIN}/pornstars/{quoted}/shorts")
    } else if target_type == "channel" {
        format!("{XH_ORIGIN}/channels/{quoted}/shorts")
    } else {
        format!("{XH_ORIGIN}/creators/{quoted}/shorts")
    };
    if page == 1 {
        base
    } else {
        format!("{base}/{page}")
    }
}

pub fn build_xhamster_profile_url(username: Option<&str>, target_type: &str) -> String {
    let target_type = {
        let trimmed = target_type.trim();
        if trimmed.is_empty() {
            "creator"
        } else {
            trimmed
        }
    }
    .to_lowercase();
    let quoted = quote(username.unwrap_or("").trim(), "");
    if matches!(target_type.as_str(), "user" | "users") {
        return format!("{XH_ORIGIN}/users/{quoted}");
    }
    if target_type == "pornstar" {
        return format!("{XH_ORIGIN}/pornstars/{quoted}");
    }
    if target_type == "channel" {
        return format!("{XH_ORIGIN}/channels/{quoted}");
    }
    format!("{XH_ORIGIN}/creators/{quoted}")
}

/// Extract `(target_type, username)` from an xHamster profile/list URL.
pub fn parse_xhamster_target_from_url(url: &str) -> Option<(String, String)> {
    if url.is_empty() {
        return None;
    }
    let path = url_path(url);
    let parts: Vec<String> = path
        .trim_matches('/')
        .split('/')
        .filter(|part| !part.is_empty())
        .map(|part| crate::parsers::util::unquote(part).trim().to_owned())
        .collect();
    if parts.is_empty() {
        return None;
    }
    let head = parts[0].to_lowercase();
    if head == "my" && parts.len() >= 2 && parts[1].eq_ignore_ascii_case("favorites") {
        return Some(("favorites".to_owned(), "_currentUser_".to_owned()));
    }
    if parts.len() < 2 {
        return None;
    }
    let slug = parts[1].trim().to_owned();
    if slug.is_empty() {
        return None;
    }
    match head.as_str() {
        "creators" => Some(("creator".to_owned(), slug)),
        "pornstars" => Some(("pornstar".to_owned(), slug)),
        "users" => {
            if slug.eq_ignore_ascii_case("profiles") {
                if parts.len() >= 3 && !parts[2].trim().is_empty() {
                    Some(("users".to_owned(), parts[2].trim().to_owned()))
                } else {
                    None
                }
            } else {
                Some(("users".to_owned(), slug))
            }
        }
        "channels" => Some(("channel".to_owned(), slug)),
        _ => None,
    }
}

/// Normalize an xHamster profile URL to its canonical profile form.
pub fn normalize_xhamster_profile_url(url: Option<&str>) -> String {
    let raw = url.unwrap_or("").trim();
    if raw.is_empty() || !is_xhamster_url(Some(raw)) {
        return String::new();
    }
    if let Some((target_type, username)) = parse_xhamster_target_from_url(raw) {
        if matches!(
            target_type.as_str(),
            "creator" | "pornstar" | "users" | "channel"
        ) {
            return build_xhamster_profile_url(Some(&username), &target_type);
        }
    }
    if is_xhamster_url(Some(raw)) {
        urljoin(raw, "")
    } else {
        String::new()
    }
}

/// Return true when the host (already lower-cased) is an xHamster host.
pub fn is_xhamster_host_name(host: &str) -> bool {
    is_xhamster_host(host)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn viewkeys_round_trip_modern_and_numeric_ids() {
        for key in ["xh_7", "xh_123456789", "xhClip01"] {
            let result = build_xhamster_video_page_url(key);
            let expected_slug = if let Some(rest) = key.strip_prefix("xh_") {
                format!("video-{rest}")
            } else {
                key.to_owned()
            };
            assert_eq!(
                result,
                format!("https://xhamster.com/videos/{expected_slug}")
            );
            assert_eq!(
                extract_xhamster_viewkey(Some(&result)),
                Some(key.to_owned())
            );
        }
        assert!(is_xhamster_url(Some(
            "https://xhamster42.desi/videos/old-video-12345678"
        )));
        assert_eq!(
            extract_xhamster_viewkey(Some("https://xhamster42.desi/videos/old-video-12345678")),
            Some("xh_12345678".to_owned())
        );
    }

    #[test]
    fn parses_profile_targets_and_shorts_lists() {
        assert_eq!(
            parse_xhamster_target_from_url("https://xhamster.com/users/profiles/nativepea222"),
            Some(("users".to_owned(), "nativepea222".to_owned()))
        );
        assert_eq!(
            parse_xhamster_target_from_url("https://xhamster.com/users/profiles"),
            None
        );
        assert!(is_xhamster_shorts_list_url(Some(
            "https://xhamster.com/creators/miuzxc/shorts"
        )));
        assert!(!is_xhamster_shorts_list_url(Some(
            "https://xhamster.com/creators/miuzxc/newest"
        )));
        assert!(is_xhamster_short_url(Some(
            "https://xhamster.com/shorts/wet-fucked-parking-lot-xhWCM4Ob"
        )));
    }
}
