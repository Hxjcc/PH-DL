//! Validate upstream origins before sending requests or site credentials.
//!
//! This is a semantic port of `backend/app/parsers/urls.py`. The URL parsing
//! intentionally mirrors Python's `urllib.parse.urlsplit` (rather than WHATWG
//! `url::Url` normalization) so origin checks cannot diverge on edge cases such
//! as missing `//`, credentials, or malformed ports.

use std::net::Ipv6Addr;
use std::sync::LazyLock;

use regex::Regex;

static XHAMSTER_HOST_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"\A(?:[a-z0-9-]+\.)*xhamster\d*\.(?:com|desi|one|tv|xxx|live)\z")
        .expect("xhamster host regex must compile")
});

const PORN_HUB_MEDIA: &[&str] = &["phncdn.com", "phprcdn.com"];
const XHAMSTER_MEDIA: &[&str] = &["xhcdn.com", "ahcdn.com"];

fn within(host: &str, domain: &str) -> bool {
    host == domain
        || host
            .strip_suffix(domain)
            .is_some_and(|prefix| prefix.ends_with('.'))
}

/// Return true when `host` is an xHamster site host (including mirrors).
pub fn is_xhamster_host(host: &str) -> bool {
    let lowered = host.trim().to_lowercase();
    let cleaned = lowered.trim_end_matches('.');
    XHAMSTER_HOST_RE.is_match(cleaned)
}

fn split_scheme(input: &str) -> Option<(String, &str)> {
    let colon = input.find(':')?;
    let token = &input[..colon];
    let mut chars = token.chars();
    let first = chars.next()?;
    if !first.is_ascii_alphabetic() {
        return None;
    }
    if !chars.all(|ch| ch.is_ascii_alphanumeric() || matches!(ch, '+' | '-' | '.')) {
        return None;
    }
    Some((token.to_ascii_lowercase(), &input[colon + 1..]))
}

fn valid_bracketed_host(host: &str) -> bool {
    if let Some(rest) = host.strip_prefix('v') {
        let Some((hex, tail)) = rest.split_once('.') else {
            return false;
        };
        !hex.is_empty() && hex.chars().all(|ch| ch.is_ascii_hexdigit()) && !tail.is_empty()
    } else {
        host.parse::<Ipv6Addr>().is_ok()
    }
}

/// Parse the netloc (without credentials) into `(hostname, port)`.
///
/// Returns `None` for malformed brackets or ports, mirroring `urlsplit` /
/// `SplitResult.port` raising `ValueError`.
fn parse_host_port(netloc: &str) -> Option<(&str, Option<u16>)> {
    let (host, port_part) = if netloc.starts_with('[') {
        let close = netloc.find(']')?;
        let host = &netloc[1..close];
        let remainder = &netloc[close + 1..];
        if !remainder.is_empty() && !remainder.starts_with(':') {
            return None;
        }
        if !valid_bracketed_host(host) {
            return None;
        }
        let port_part = remainder.strip_prefix(':');
        (host, port_part)
    } else {
        if netloc.contains('[') || netloc.contains(']') {
            return None;
        }
        match netloc.find(':') {
            Some(index) => (&netloc[..index], Some(&netloc[index + 1..])),
            None => (netloc, None),
        }
    };

    let port = match port_part {
        None | Some("") => None,
        Some(raw) => {
            if !raw.bytes().all(|byte| byte.is_ascii_digit()) {
                return None;
            }
            let value: u32 = raw.parse().ok()?;
            if value > u32::from(u16::MAX) {
                return None;
            }
            Some(value as u16)
        }
    };

    Some((host, port))
}

/// Extract the normalized upstream host if the URL is HTTPS (or legacy HTTP
/// when `legacy_http` is true) on a default port and contains no credentials.
pub fn upstream_host(url: &str, legacy_http: bool) -> String {
    if url.contains('\\')
        || url
            .chars()
            .any(|ch| (ch as u32) <= 32 || (ch as u32) == 127)
    {
        return String::new();
    }

    let Some((scheme, rest)) = split_scheme(url) else {
        return String::new();
    };
    let is_https = scheme == "https";
    let is_legacy_http = legacy_http && scheme == "http";
    if !is_https && !is_legacy_http {
        return String::new();
    }

    let Some(after_slashes) = rest.strip_prefix("//") else {
        return String::new();
    };
    let netloc_end = after_slashes
        .find(['/', '?', '#'])
        .unwrap_or(after_slashes.len());
    let netloc = &after_slashes[..netloc_end];
    if netloc.is_empty() {
        return String::new();
    }

    // `urlsplit` treats any `@` in the authority as userinfo (even an empty
    // one), and `upstream_host` rejects any URL with username/password.
    if netloc.contains('@') {
        return String::new();
    }
    // Python rejects netlocs whose NFKC normalization introduces URL
    // delimiters; conservatively reject non-ASCII punctuation in the authority.
    if netloc
        .chars()
        .any(|ch| !ch.is_ascii() && !ch.is_alphanumeric())
    {
        return String::new();
    }

    let Some((host, port)) = parse_host_port(netloc) else {
        return String::new();
    };

    let port_ok = match port {
        None => true,
        Some(443) if is_https => true,
        Some(80) if is_legacy_http => true,
        Some(_) => false,
    };
    if !port_ok {
        return String::new();
    }

    let lowered = host.to_lowercase();
    lowered.trim_end_matches('.').to_owned()
}

/// Return true when `url` points at the requested site's host allowlist.
pub fn is_site_url(url: &str, site: &str, legacy_http: bool) -> bool {
    let host = upstream_host(url, legacy_http);
    if site == "xhamster" {
        is_xhamster_host(&host)
    } else {
        within(&host, "pornhub.com")
    }
}

/// Return true when site credentials/cookies may be attached to `url`.
pub fn is_cookie_origin(url: &str, site: &str) -> bool {
    let host = upstream_host(url, false);
    let domain = if site == "xhamster" {
        "xhamster.com"
    } else {
        "pornhub.com"
    };
    within(&host, domain)
}

/// Return true when `url` points at a site host or one of its media CDNs.
pub fn is_media_url(url: &str, site: &str) -> bool {
    let host = upstream_host(url, false);
    let cdns = if site == "xhamster" {
        XHAMSTER_MEDIA
    } else {
        PORN_HUB_MEDIA
    };
    is_site_url(url, site, false) || cdns.iter().any(|domain| within(&host, domain))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn xhamster_host_matches_supported_mirrors_and_subdomains() {
        for host in [
            "xhamster.com",
            "www.xhamster.com",
            "xhamster2.com",
            "xhamster12345.com",
            "xhamster.desi",
            "a.b.xhamster3.desi",
            "xhamster.one",
            "xhamster.tv",
            "xhamster.xxx",
            "xhamster.live",
            "cn.xhamster9.live",
            "xhamster.com.",
            "  WWW.XHAMSTER2.COM.  ",
            "-leading-hyphen.xhamster.com",
        ] {
            assert!(is_xhamster_host(host), "expected xhamster host: {host:?}");
        }

        for host in [
            "",
            ".",
            "..",
            "xhamster.org",
            "xhamster.com.evil.com",
            "evilxhamster.com",
            "xhamster..com",
            ".xhamster.com",
            "xhamster",
            "xhamster.",
            "xhamster.desitv",
            "xhamster2.co",
            "pornhub.com",
        ] {
            assert!(
                !is_xhamster_host(host),
                "unexpected xhamster host: {host:?}"
            );
        }
    }

    #[test]
    fn upstream_host_accepts_https_and_default_ports() {
        assert_eq!(
            upstream_host("https://www.pornhub.com/watch", false),
            "www.pornhub.com"
        );
        assert_eq!(
            upstream_host("https://www.pornhub.com:443/watch", false),
            "www.pornhub.com"
        );
        assert_eq!(
            upstream_host("https://www.pornhub.com:0443/watch", false),
            "www.pornhub.com"
        );
        assert_eq!(
            upstream_host("https://www.pornhub.com:/watch", false),
            "www.pornhub.com"
        );
        assert_eq!(
            upstream_host("HTTPS://WWW.PORNHUB.COM/Path", false),
            "www.pornhub.com"
        );
        assert_eq!(
            upstream_host("https://www.pornhub.com./watch", false),
            "www.pornhub.com"
        );
        assert_eq!(
            upstream_host("https://www.pornhub.com../watch", false),
            "www.pornhub.com"
        );
        assert_eq!(
            upstream_host("https://www.pornhub.com/@model?x=@y#@z", false),
            "www.pornhub.com"
        );
        assert_eq!(upstream_host("https://[::1]/watch", false), "::1");
        assert_eq!(upstream_host("https://[::1]:443/watch", false), "::1");
        assert_eq!(upstream_host("https://[::1]:0443/watch", false), "::1");
        assert_eq!(
            upstream_host("https://www.pornhub.com%2e.evil.com/watch", false),
            "www.pornhub.com%2e.evil.com"
        );
        assert_eq!(
            upstream_host("https://www.pornhub.com..evil.com/watch", false),
            "www.pornhub.com..evil.com"
        );
    }

    #[test]
    fn upstream_host_rejects_non_default_ports_and_malformed_ports() {
        for url in [
            "https://www.pornhub.com:8443/watch",
            "https://www.pornhub.com:80/watch",
            "https://www.pornhub.com:0/watch",
            "https://www.pornhub.com:abc/watch",
            "https://www.pornhub.com:+443/watch",
            "https://www.pornhub.com:-1/watch",
            "https://www.pornhub.com:65536/watch",
            "https://www.pornhub.com:443:80/watch",
            "https://www.pornhub.com: 443/watch",
            "https://www.pornhub.com:443 /watch",
        ] {
            assert_eq!(upstream_host(url, false), "", "url={url:?}");
        }
    }

    #[test]
    fn upstream_host_handles_legacy_http_flag() {
        assert_eq!(upstream_host("http://www.pornhub.com/watch", false), "");
        assert_eq!(
            upstream_host("http://www.pornhub.com/watch", true),
            "www.pornhub.com"
        );
        assert_eq!(
            upstream_host("http://www.pornhub.com:80/watch", true),
            "www.pornhub.com"
        );
        assert_eq!(upstream_host("http://www.pornhub.com:443/watch", true), "");
        assert_eq!(upstream_host("http://www.pornhub.com:8080/watch", true), "");
        assert_eq!(
            upstream_host("https://www.pornhub.com/watch", true),
            "www.pornhub.com"
        );
    }

    #[test]
    fn upstream_host_rejects_credentials() {
        for url in [
            "https://user:pass@www.pornhub.com/watch",
            "https://user@www.pornhub.com/watch",
            "https://@www.pornhub.com/watch",
            "https://:@www.pornhub.com/watch",
            "https://www.pornhub.com@evil.com/watch",
            "https://user:pass@www.pornhub.com:443/watch",
            "https://user@[::1]/watch",
        ] {
            assert_eq!(upstream_host(url, false), "", "url={url:?}");
        }
    }

    #[test]
    fn upstream_host_rejects_control_characters_and_backslashes() {
        for url in [
            "https://www.pornhub.com\\@evil.com/watch",
            "https://www.pornhub.com\\watch",
            "https://www.pornhub.com/watch ",
            " https://www.pornhub.com/watch",
            "https://www.pornhub.com\t/watch",
            "https://www.pornhub.com\n/watch",
            "https://www.pornhub.com\r/watch",
            "https://www.pornhub.com\0/watch",
            "https://www.pornhub.com\u{7f}/watch",
            "https://www.pornhub.com/watch?q=a b",
        ] {
            assert_eq!(upstream_host(url, false), "", "url={url:?}");
        }
    }

    #[test]
    fn upstream_host_rejects_scheme_and_authority_confusion() {
        for url in [
            "",
            "www.pornhub.com/watch",
            "//www.pornhub.com/watch",
            "https:www.pornhub.com/watch",
            "https:/www.pornhub.com/watch",
            "https:///www.pornhub.com/watch",
            "https://",
            "https:///",
            "://www.pornhub.com/watch",
            "ftp://www.pornhub.com/watch",
            "javascript://www.pornhub.com/%0a",
            "https://evil.com＠www.pornhub.com/watch",
            "https://[::1/watch",
            "https://::1]/watch",
            "https://[not-an-ipv6]/watch",
            "https://[127.0.0.1]/watch",
            "https://[::1]extra/watch",
            "https://:443/watch",
        ] {
            assert_eq!(upstream_host(url, false), "", "url={url:?}");
        }
    }

    #[test]
    fn site_url_checks_pornhub_hosts_and_subdomains() {
        for url in [
            "https://pornhub.com/watch",
            "https://www.pornhub.com/watch",
            "https://sub.www.pornhub.com/watch",
            "https://www.pornhub.com:443/watch",
            "https://www.pornhub.com./watch",
        ] {
            assert!(is_site_url(url, "pornhub", false), "url={url:?}");
        }

        for url in [
            "https://evilpornhub.com/watch",
            "https://pornhub.com.evil.com/watch",
            "https://pornhub.com%2e.evil.com/watch",
            "http://www.pornhub.com/watch",
            "https://www.pornhub.com:8443/watch",
            "https://user@www.pornhub.com/watch",
        ] {
            assert!(!is_site_url(url, "pornhub", false), "url={url:?}");
        }

        assert!(is_site_url("http://www.pornhub.com/watch", "pornhub", true));
        // Any site string other than the exact "xhamster" uses the PH branch.
        assert!(is_site_url(
            "https://www.pornhub.com/watch",
            "XHAMSTER",
            false
        ));
        assert!(!is_site_url(
            "https://xhamster.com/watch",
            "XHAMSTER",
            false
        ));
    }

    #[test]
    fn site_url_checks_xhamster_mirrors() {
        for url in [
            "https://xhamster.com/videos",
            "https://www.xhamster2.com/videos",
            "https://xhamster.desi/videos",
            "https://xhamster.one/videos",
            "https://a.b.xhamster3.tv/videos",
            "https://xhamster.xxx/videos",
            "https://xhamster.live/videos",
            "https://xhamster.com./videos",
        ] {
            assert!(is_site_url(url, "xhamster", false), "url={url:?}");
        }

        for url in [
            "https://xhamster.org/videos",
            "https://xhamster.com.evil.com/videos",
            "https://evilxhamster.com/videos",
            "https://www.pornhub.com/watch",
            "http://xhamster.com/videos",
            "https://xhamster.com:8443/videos",
        ] {
            assert!(!is_site_url(url, "xhamster", false), "url={url:?}");
        }

        assert!(is_site_url("http://xhamster.com/videos", "xhamster", true));
        assert!(is_site_url(
            "http://www.xhamster2.desi/videos",
            "xhamster",
            true
        ));
    }

    #[test]
    fn cookie_origin_only_allows_the_primary_site_domain() {
        for url in [
            "https://pornhub.com/",
            "https://www.pornhub.com/login",
            "https://a.b.pornhub.com/login",
            "https://www.pornhub.com:443/login",
        ] {
            assert!(is_cookie_origin(url, "pornhub"), "url={url:?}");
        }

        for url in [
            "https://cdn.phncdn.com/video.mp4",
            "https://phprcdn.com/video.mp4",
            "http://www.pornhub.com/login",
            "https://www.pornhub.com:8443/login",
            "https://pornhub.com.evil.com/login",
            "https://user@www.pornhub.com/login",
        ] {
            assert!(!is_cookie_origin(url, "pornhub"), "url={url:?}");
        }

        for url in [
            "https://xhamster.com/login",
            "https://www.xhamster.com/login",
            "https://m.xhamster.com/login",
            "https://xhamster.com:443/login",
        ] {
            assert!(is_cookie_origin(url, "xhamster"), "url={url:?}");
        }

        for url in [
            "https://xhamster2.com/login",
            "https://xhamster.desi/login",
            "https://xhamster.one/login",
            "https://www.xhamster.com.evil.com/login",
            "http://xhamster.com/login",
            "https://ip230613647.ahcdn.com/key=abc/media=hls4/index.m3u8",
            "https://video-h.xhcdn.com/key=abc/index.m3u8",
        ] {
            assert!(!is_cookie_origin(url, "xhamster"), "url={url:?}");
        }
    }

    #[test]
    fn media_url_allows_site_and_cdn_hosts_only() {
        for url in [
            "https://www.pornhub.com/watch",
            "https://www.phncdn.com/video.mp4",
            "https://cdn.phncdn.com/key=abc/video.mp4",
            "https://phncdn.com/video.mp4",
            "https://phprcdn.com/video.mp4",
            "https://ev.phprcdn.com/video.mp4",
            "https://www.phncdn.com:443/video.mp4",
        ] {
            assert!(is_media_url(url, "pornhub"), "url={url:?}");
        }

        for url in [
            "https://phncdn.com.evil.com/video.mp4",
            "https://evilphncdn.com/video.mp4",
            "https://www.xhcdn.com/video.mp4",
            "https://ip1.ahcdn.com/video.mp4",
            "https://xhamster.com/videos",
            "http://www.phncdn.com/video.mp4",
            "https://www.phncdn.com:8443/video.mp4",
        ] {
            assert!(!is_media_url(url, "pornhub"), "url={url:?}");
        }

        for url in [
            "https://xhamster.com/videos",
            "https://www.xhamster2.com/videos",
            "https://xhamster.desi/videos",
            "https://xhcdn.com/key=abc/media=hls4/index.m3u8",
            "https://video-h.xhcdn.com/key=abc/index.m3u8",
            "https://ahcdn.com/key=abc/media=hls4/index.m3u8",
            "https://ip230613647.ahcdn.com/key=abc/media=hls4/index.m3u8",
            "https://ip230613647.ahcdn.com:443/key=abc/media=hls4/index.m3u8",
        ] {
            assert!(is_media_url(url, "xhamster"), "url={url:?}");
        }

        for url in [
            "https://xhcdn.com.evil.com/key=abc/index.m3u8",
            "https://evilxhcdn.com/key=abc/index.m3u8",
            "https://www.phncdn.com/video.mp4",
            "https://cdn.phprcdn.com/video.mp4",
            "https://www.pornhub.com/watch",
            "http://video-h.xhcdn.com/key=abc/index.m3u8",
            "https://ip230613647.ahcdn.com:8443/key=abc/media=hls4/index.m3u8",
        ] {
            assert!(!is_media_url(url, "xhamster"), "url={url:?}");
        }
    }
}
