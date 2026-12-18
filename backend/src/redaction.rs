//! Diagnostic redaction matching `backend/app/redaction.py`.

use std::sync::LazyLock;

use regex::Regex;

use crate::urlsplit::{parse_qsl, quote_plus, urlsplit, urlunsplit};

static URL_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r#"(?i)\b(?:https?|socks(?:4a?|5h?))://[^\s<>'"]+"#).expect("url regex must compile")
});
static CREDENTIAL_HEADER_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?i)\b(set-cookie|cookie|(?:proxy-)?authorization)(:\s*)[^\r\n]+")
        .expect("credential header regex must compile")
});
static CREDENTIAL_VALUE_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(
        r#"(?i)\b(password|client_?key|send_?key|access_?token|proxy_?pass|csrf_?token)("?\s*[:=]\s*)(?:"[^"\r\n]*"|'[^'\r\n]*'|[^,\s&}]+)"#,
    )
    .expect("credential value regex must compile")
});
static PAGE_VALUE_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^[0-9]{1,8}$").expect("page regex must compile"));
static VIEWKEY_VALUE_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^[A-Za-z0-9_-]{1,128}$").expect("viewkey regex must compile"));

fn redact_userinfo(url: &str) -> String {
    let mut out = String::with_capacity(url.len());
    let mut rest = url;
    loop {
        let Some(idx) = rest.find("://") else {
            out.push_str(rest);
            break;
        };
        let authority_start = idx + 3;
        out.push_str(&rest[..authority_start]);
        let after = &rest[authority_start..];
        let end = after.find(['/', '?', '#']).unwrap_or(after.len());
        let authority = &after[..end];
        if let Some(at) = authority.rfind('@') {
            out.push_str("***@");
            out.push_str(&authority[at + 1..]);
        } else {
            out.push_str(authority);
        }
        rest = &after[end..];
        if rest.is_empty() {
            break;
        }
    }
    out
}

fn clean_url(matched: &str) -> String {
    let url = redact_userinfo(matched);
    match urlsplit(&url) {
        Ok(parsed) => {
            let public: Vec<(String, String)> = parse_qsl(&parsed.query)
                .into_iter()
                .filter(|(key, value)| {
                    (key == "page" && PAGE_VALUE_RE.is_match(value))
                        || (key == "viewkey" && VIEWKEY_VALUE_RE.is_match(value))
                })
                .collect();
            let encoded_query = public
                .iter()
                .map(|(key, value)| format!("{}={}", quote_plus(key), quote_plus(value)))
                .collect::<Vec<_>>()
                .join("&");
            urlunsplit(
                &parsed.scheme,
                &parsed.netloc,
                &parsed.path,
                &encoded_query,
                "",
            )
        }
        Err(()) => url.split(['?', '#']).next().unwrap_or("").to_owned(),
    }
}

/// Remove credentials and signed request details from published diagnostics.
///
/// This mirrors `backend/app/redaction.py::redact_diagnostic`: explicit secrets
/// are replaced longest-first, then credential headers/values are masked, URL
/// userinfo and non-allowlisted query parameters are stripped, carriage returns
/// are converted to spaces, and the result is truncated to 4096 characters.
pub fn redact_diagnostic(message: &str, secrets: &[String]) -> String {
    let mut text = message.to_owned();
    let mut ordered: Vec<&String> = secrets.iter().filter(|secret| !secret.is_empty()).collect();
    ordered.sort_by_key(|secret| std::cmp::Reverse(secret.chars().count()));
    for secret in ordered {
        if text.contains(secret.as_str()) {
            text = text.replace(secret.as_str(), "***");
        }
    }
    text = CREDENTIAL_HEADER_RE
        .replace_all(&text, "${1}${2}***")
        .into_owned();
    text = CREDENTIAL_VALUE_RE
        .replace_all(&text, "${1}${2}***")
        .into_owned();
    text = URL_RE
        .replace_all(&text, |caps: &regex::Captures<'_>| clean_url(&caps[0]))
        .into_owned();
    text = text.replace('\r', " ");
    text.chars().take(4096).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn secrets(values: &[&str]) -> Vec<String> {
        values.iter().map(|v| (*v).to_owned()).collect()
    }

    #[test]
    fn redacts_explicit_secrets_longest_first() {
        let out = redact_diagnostic("abcabcdef", &secrets(&["abc", "abcdef"]));
        assert_eq!(out, "******");
        assert_eq!(
            redact_diagnostic("token=abcabcdef", &secrets(&["abcdef", "abc"])),
            "token=******"
        );
        assert_eq!(redact_diagnostic("", &secrets(&["secret"])), "");
    }

    #[test]
    fn redacts_credential_headers_and_values() {
        let msg = "Cookie: a=1; b=2\nAuthorization: Bearer top-secret\nauthorization: basic xyz\nProxy-Authorization: abc\nSet-Cookie: sid=1; Path=/\npassword=hunter2 access_token='abc def' client_key: \"keyvalue\" sendkey=abc csrf_token=123";
        let out = redact_diagnostic(msg, &[]);
        assert!(out.contains("Cookie: ***"), "out={out}");
        assert!(out.contains("Authorization: ***"), "out={out}");
        assert!(out.contains("authorization: ***"), "out={out}");
        assert!(out.contains("Proxy-Authorization: ***"), "out={out}");
        assert!(out.contains("Set-Cookie: ***"), "out={out}");
        assert!(out.contains("password=***"), "out={out}");
        assert!(out.contains("access_token=***"), "out={out}");
        assert!(out.contains("client_key: ***"), "out={out}");
        assert!(out.contains("sendkey=***"), "out={out}");
        assert!(out.contains("csrf_token=***"), "out={out}");
        assert!(!out.contains("hunter2"));
        assert!(!out.contains("keyvalue"));
    }

    #[test]
    fn strips_url_userinfo_and_disallowed_query_params() {
        let msg = "GET https://user:pass@example.com/path?page=12&viewkey=Ab_c-9&token=secret&page=123456789&viewkey=a%20b done";
        let out = redact_diagnostic(msg, &[]);
        assert_eq!(
            out,
            "GET https://***@example.com/path?page=12&viewkey=Ab_c-9 done"
        );
        let out = redact_diagnostic("http://a:b@host/x?foo=bar&page=abc&viewkey=bad.value", &[]);
        assert_eq!(out, "http://***@host/x");
        let out = redact_diagnostic("https://host/path?viewkey=%41bc_1&page=%31", &[]);
        assert_eq!(out, "https://host/path?viewkey=Abc_1&page=1");
        let out = redact_diagnostic("https://host/path?page=1&page=12345678&page=123456789", &[]);
        assert_eq!(out, "https://host/path?page=1&page=12345678");
    }

    #[test]
    fn handles_socks_urls_malformed_urls_and_carriage_returns() {
        let out = redact_diagnostic("socks5h://u:p@proxy.example:1080/a?x=1\rnext", &[]);
        assert_eq!(out, "socks5h://***@proxy.example:1080/a next");
        // The malformed URL keeps the already-redacted userinfo prefix and
        // splits at the first '?' or '#' just like Python's fallback branch.
        let out = redact_diagnostic("https://[::1/path?secret=1 tail", &[]);
        assert_eq!(out, "https://[::1/path tail");
        let out = redact_diagnostic("https://user:pw@[::1/path?secret=1", &[]);
        assert_eq!(out, "https://***@[::1/path");
    }

    #[test]
    fn truncates_at_character_boundary_4096() {
        let input = format!("{}你好", "a".repeat(4100));
        let out = redact_diagnostic(&input, &[]);
        assert_eq!(out.chars().count(), 4096);
        assert!(out.chars().all(|ch| ch == 'a'));
        let input = format!("{}你a", "b".repeat(4095));
        let out = redact_diagnostic(&input, &[]);
        assert_eq!(out.chars().count(), 4096);
        assert!(out.ends_with('你'));
    }
}
