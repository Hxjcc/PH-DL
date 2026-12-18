//! Small URL/string helpers that mirror Python's `urllib.parse` behavior used by
//! the parsers.

use std::collections::BTreeMap;

use url::Url;

/// Percent-encode a string with a configurable safe character set.
///
/// Mirrors `urllib.parse.quote(value, safe=safe_chars)` for UTF-8 input.
pub fn quote(value: &str, safe_chars: &str) -> String {
    let mut out = String::with_capacity(value.len());
    for &byte in value.as_bytes() {
        let ch = byte as char;
        if byte.is_ascii_alphanumeric()
            || matches!(byte, b'-' | b'_' | b'.' | b'~')
            || (safe_chars.is_ascii() && safe_chars.as_bytes().contains(&byte))
            || (!safe_chars.is_empty() && safe_chars.contains(ch))
        {
            out.push(ch);
        } else {
            use std::fmt::Write;
            let _ = write!(out, "%{byte:02X}");
        }
    }
    out
}

/// Percent-decode a path/query component (lossy UTF-8), mirroring
/// `urllib.parse.unquote` closely enough for URL path parsing.
pub fn unquote(value: &str) -> String {
    let bytes = value.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while index < bytes.len() {
        if bytes[index] == b'%' && index + 2 < bytes.len() {
            let hi = hex_value(bytes[index + 1]);
            let lo = hex_value(bytes[index + 2]);
            if let (Some(hi), Some(lo)) = (hi, lo) {
                out.push((hi << 4) | lo);
                index += 3;
                continue;
            }
        }
        out.push(bytes[index]);
        index += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn hex_value(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        b'A'..=b'F' => Some(byte - b'A' + 10),
        _ => None,
    }
}

/// Encode key/value pairs like `urllib.parse.urlencode` (quote_plus).
pub fn urlencode<I>(pairs: I) -> String
where
    I: IntoIterator<Item = (String, String)>,
{
    let mut serializer = url::form_urlencoded::Serializer::new(String::new());
    for (key, value) in pairs {
        serializer.append_pair(&key, &value);
    }
    serializer.finish()
}

/// Join a base URL with a reference, mirroring `urllib.parse.urljoin`.
pub fn urljoin(base: &str, reference: &str) -> String {
    let reference = reference.trim();
    if reference.is_empty() {
        return base.to_owned();
    }
    if let Ok(base_url) = Url::parse(base) {
        if let Ok(joined) = base_url.join(reference) {
            return joined.to_string();
        }
    }
    if let Ok(absolute) = Url::parse(reference) {
        return absolute.to_string();
    }
    reference.to_owned()
}

/// Return the parsed URL path (without query/fragment), percent-decoded.
pub fn url_path(url: &str) -> String {
    if let Ok(parsed) = Url::parse(url) {
        return parsed.path().to_owned();
    }
    // Handle relative URLs like `/model/alice?x=1`
    let before_query = url.split(['?', '#']).next().unwrap_or("");
    if let Some(scheme_pos) = before_query.find("://") {
        let rest = &before_query[scheme_pos + 3..];
        return match rest.find('/') {
            Some(slash) => rest[slash..].to_owned(),
            None => "/".to_owned(),
        };
    }
    if before_query.starts_with('/') {
        before_query.to_owned()
    } else {
        String::new()
    }
}

/// Return path segments (non-empty, percent-decoded, trimmed).
pub fn path_parts(url: &str) -> Vec<String> {
    let path = url_path(url);
    path.trim_matches('/')
        .split('/')
        .filter(|part| !part.is_empty())
        .map(|part| unquote(part).trim().to_owned())
        .collect()
}

/// Return path segments without percent-decoding.
pub fn raw_path_parts(url: &str) -> Vec<String> {
    let path = url_path(url);
    path.trim_matches('/')
        .split('/')
        .filter(|part| !part.is_empty())
        .map(str::to_owned)
        .collect()
}

/// Parse a query string into a decoded map (last value wins, like `dict(parse_qsl)`).
pub fn parse_query_map(url: &str) -> BTreeMap<String, String> {
    let mut result = BTreeMap::new();
    let query = if let Ok(parsed) = Url::parse(url) {
        parsed.query().unwrap_or("").to_owned()
    } else {
        url.split_once('?')
            .map(|(_, query)| query.split('#').next().unwrap_or("").to_owned())
            .unwrap_or_default()
    };
    for (key, value) in url::form_urlencoded::parse(query.as_bytes()) {
        result.insert(key.into_owned(), value.into_owned());
    }
    result
}

/// `os.path.basename`-like helper for URLs/strings.
pub fn basename(value: &str) -> String {
    let trimmed = value.trim_end_matches('/');
    trimmed.rsplit('/').next().unwrap_or(trimmed).to_owned()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn quote_and_unquote_roundtrip() {
        assert_eq!(
            quote("hello world/测试", ""),
            "hello%20world%2F%E6%B5%8B%E8%AF%95"
        );
        assert_eq!(unquote("hello%20world%2F%E6%B5%8B"), "hello world/测");
    }

    #[test]
    fn urljoin_handles_relative_and_protocol_relative() {
        assert_eq!(
            urljoin(
                "https://www.pornhub.com/users/x/subscriptions",
                "//cdn.example/a.jpg"
            ),
            "https://cdn.example/a.jpg"
        );
        assert_eq!(
            urljoin(
                "https://www.pornhub.com/view_video.php?viewkey=x",
                "/view_video.php?viewkey=y"
            ),
            "https://www.pornhub.com/view_video.php?viewkey=y"
        );
    }

    #[test]
    fn path_helpers_match_urlparse_behavior() {
        assert_eq!(
            path_parts("https://xhamster.com/users/profiles/nativepea222"),
            vec!["users", "profiles", "nativepea222"]
        );
        assert_eq!(
            raw_path_parts("/model/aquari?duplicate=1"),
            vec!["model", "aquari"]
        );
        assert_eq!(basename("https://xhamster.com/videos/abc/"), "abc");
    }
}
