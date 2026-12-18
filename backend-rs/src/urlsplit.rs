//! Small Python-`urllib.parse.urlsplit`-compatible parser used by auth, config,
//! and diagnostic redaction. Python tolerates several URL shapes that the WHATWG
//! `url` crate normalizes differently, so these checks intentionally mirror
//! `urllib.parse` behavior.

use std::net::Ipv6Addr;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct SplitUrl {
    pub scheme: String,
    pub netloc: String,
    pub path: String,
    pub query: String,
    pub fragment: String,
}

impl SplitUrl {
    pub(crate) fn hostname(&self) -> Option<String> {
        let hostinfo = match self.netloc.rsplit_once('@') {
            Some((_, host)) => host,
            None => self.netloc.as_str(),
        };
        let host = if let Some(rest) = hostinfo.strip_prefix('[') {
            let end = rest.find(']')?;
            &rest[..end]
        } else {
            hostinfo.split(':').next().unwrap_or("")
        };
        if host.is_empty() {
            None
        } else {
            Some(host.to_lowercase())
        }
    }

    pub(crate) fn port(&self) -> Result<Option<u16>, ()> {
        let hostinfo = match self.netloc.rsplit_once('@') {
            Some((_, host)) => host,
            None => self.netloc.as_str(),
        };
        let port_str = if let Some(rest) = hostinfo.strip_prefix('[') {
            let Some(end) = rest.find(']') else {
                return Err(());
            };
            let remainder = &rest[end + 1..];
            if let Some(port) = remainder.strip_prefix(':') {
                port
            } else if remainder.is_empty() {
                return Ok(None);
            } else {
                return Err(());
            }
        } else if let Some((_, port)) = hostinfo.rsplit_once(':') {
            port
        } else {
            return Ok(None);
        };
        if port_str.is_empty() {
            return Ok(None);
        }
        if !port_str.bytes().all(|b| b.is_ascii_digit()) {
            return Err(());
        }
        let value: u32 = port_str.parse().map_err(|_| ())?;
        if value > u32::from(u16::MAX) {
            return Err(());
        }
        Ok(Some(value as u16))
    }

    pub(crate) fn has_userinfo(&self) -> bool {
        self.netloc.contains('@')
    }

    pub(crate) fn raw_userinfo(&self) -> Option<&str> {
        self.netloc.rfind('@').map(|index| &self.netloc[..index])
    }

    pub(crate) fn raw_password(&self) -> Option<&str> {
        let userinfo = self.raw_userinfo()?;
        let (_, password) = userinfo.split_once(':')?;
        Some(password)
    }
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

/// Parse `input` similarly to `urllib.parse.urlsplit`.
///
/// Returns `Err(())` for malformed bracketed hosts (matching Python's
/// `ValueError: Invalid IPv6 URL` / invalid bracket address behavior).
pub(crate) fn urlsplit(input: &str) -> Result<SplitUrl, ()> {
    // Python 3.10+ strips leading C0 controls and spaces, and removes ASCII
    // tab/newline/CR characters from the input before parsing.
    let trimmed = input.trim_start_matches(|ch: char| (ch as u32) <= 0x20);
    let cleaned: String = trimmed
        .chars()
        .filter(|ch| !matches!(ch, '\t' | '\r' | '\n'))
        .collect();
    let input = cleaned.as_str();

    let (scheme, rest) = split_scheme(input);
    let mut netloc = String::new();
    let remaining = if let Some(after) = rest.strip_prefix("//") {
        let end = after.find(['/', '?', '#']).unwrap_or(after.len());
        netloc = after[..end].to_owned();
        &after[end..]
    } else {
        rest
    };

    validate_netloc(&netloc)?;

    let (before_fragment, fragment) = match remaining.find('#') {
        Some(index) => (&remaining[..index], &remaining[index + 1..]),
        None => (remaining, ""),
    };
    let (path, query) = match before_fragment.find('?') {
        Some(index) => (&before_fragment[..index], &before_fragment[index + 1..]),
        None => (before_fragment, ""),
    };

    Ok(SplitUrl {
        scheme,
        netloc,
        path: path.to_owned(),
        query: query.to_owned(),
        fragment: fragment.to_owned(),
    })
}

fn split_scheme(input: &str) -> (String, &str) {
    let Some(colon) = input.find(':') else {
        return (String::new(), input);
    };
    let token = &input[..colon];
    let mut chars = token.chars();
    let Some(first) = chars.next() else {
        return (String::new(), input);
    };
    if !first.is_ascii_alphabetic() {
        return (String::new(), input);
    }
    if !chars.all(|ch| ch.is_ascii_alphanumeric() || matches!(ch, '+' | '-' | '.')) {
        return (String::new(), input);
    }
    (token.to_ascii_lowercase(), &input[colon + 1..])
}

fn validate_netloc(netloc: &str) -> Result<(), ()> {
    if netloc.is_empty() {
        return Ok(());
    }
    // Python rejects characters whose NFKC normalization introduces URL
    // delimiters. Catch the key compatibility characters without pulling in a
    // Unicode normalization dependency.
    if netloc.chars().any(|ch| {
        matches!(
            ch,
            '\u{FF0F}'
                | '\u{FF1F}'
                | '\u{FF03}'
                | '\u{FF20}'
                | '\u{FF1A}'
                | '\u{2044}'
                | '\u{FF3C}'
                | '\u{29F5}'
        )
    }) {
        return Err(());
    }
    let hostinfo = match netloc.rsplit_once('@') {
        Some((_, host)) => host,
        None => netloc,
    };
    if hostinfo.starts_with('[') {
        let Some(end) = hostinfo.find(']') else {
            return Err(());
        };
        if hostinfo[1..end].contains(['[', ']']) || hostinfo[end + 1..].contains(['[', ']']) {
            return Err(());
        }
        if !valid_bracketed_host(&hostinfo[1..end]) {
            return Err(());
        }
        let remainder = &hostinfo[end + 1..];
        if !remainder.is_empty() && !remainder.starts_with(':') {
            return Err(());
        }
        if netloc[..netloc.len() - hostinfo.len()].contains(['[', ']']) {
            return Err(());
        }
        Ok(())
    } else if netloc.contains(['[', ']']) {
        Err(())
    } else {
        Ok(())
    }
}

pub(crate) fn urlunsplit(
    scheme: &str,
    netloc: &str,
    path: &str,
    query: &str,
    fragment: &str,
) -> String {
    let mut url = String::new();
    if !netloc.is_empty() {
        if !scheme.is_empty() {
            url.push_str(scheme);
            url.push(':');
        }
        url.push_str("//");
        url.push_str(netloc);
    } else if !scheme.is_empty() {
        url.push_str(scheme);
        url.push(':');
    }
    url.push_str(path);
    if !query.is_empty() {
        url.push('?');
        url.push_str(query);
    }
    if !fragment.is_empty() {
        url.push('#');
        url.push_str(fragment);
    }
    url
}

/// Python `urllib.parse.unquote` (UTF-8, errors="replace").
pub(crate) fn unquote(value: &str) -> String {
    let bytes = value.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' && i + 2 < bytes.len() {
            if let (Some(hi), Some(lo)) = (hex_val(bytes[i + 1]), hex_val(bytes[i + 2])) {
                out.push((hi << 4) | lo);
                i += 3;
                continue;
            }
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

/// Python `urllib.parse.unquote_plus` (UTF-8, errors="replace").
pub(crate) fn unquote_plus(value: &str) -> String {
    unquote(&value.replace('+', " "))
}

fn hex_val(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        b'A'..=b'F' => Some(byte - b'A' + 10),
        _ => None,
    }
}

/// Python `urllib.parse.quote_plus` with default safe characters.
pub(crate) fn quote_plus(value: &str) -> String {
    let mut out = String::new();
    for byte in value.as_bytes() {
        match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'_' | b'.' | b'-' | b'~' => {
                out.push(*byte as char);
            }
            b' ' => out.push('+'),
            other => out.push_str(&format!("%{other:02X}")),
        }
    }
    out
}

/// Python `urllib.parse.quote(value, safe="")`.
pub(crate) fn quote(value: &str) -> String {
    let mut out = String::new();
    for byte in value.as_bytes() {
        match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'_' | b'.' | b'-' | b'~' => {
                out.push(*byte as char);
            }
            other => out.push_str(&format!("%{other:02X}")),
        }
    }
    out
}

/// Python `parse_qsl` defaults (`keep_blank_values=False`, `separator="&"`).
pub(crate) fn parse_qsl(query: &str) -> Vec<(String, String)> {
    let mut out = Vec::new();
    for field in query.split('&') {
        if field.is_empty() {
            continue;
        }
        let (raw_name, raw_value) = match field.split_once('=') {
            Some((name, value)) => (name, Some(value)),
            None => (field, None),
        };
        let value = raw_value.unwrap_or("");
        if value.is_empty() {
            continue;
        }
        out.push((unquote_plus(raw_name), unquote_plus(value)));
    }
    out
}
