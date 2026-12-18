//! OpenResty Proof-of-Work (PoW) JS challenge detection and solver.
//!
//! Semantic port of `backend/app/parsers/challenge.py`.

use std::sync::LazyLock;

use regex::Regex;

pub const MAX_CHALLENGE_SOLVES: usize = 6;
const MAX_FACTOR_STEPS: u64 = 1_000_000;
const MAX_SAFE_INTEGER: i128 = 1i128 << 53;

static COMMENT_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"(?s)/\*.*?\*/").expect("comment regex must compile"));
static WHITESPACE_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"\s+").expect("whitespace regex must compile"));
static P_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"varp=(\d+);").expect("p regex must compile"));
static S_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"vars=(\d+);").expect("s regex must compile"));
static NONCE_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new("\":\"\\+s\\+\":(\\d+):1").expect("nonce regex must compile"));
static BRANCH_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"if\(\(s>>(\d+)\)&1\)p([+-])=([\d*]+);elsep([+-])=([\d*]+);")
        .expect("branch regex must compile")
});
static TAIL_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r";p([+-])=([\d*]+);n=leastFactor").expect("tail regex must compile")
});

/// Return true when `html` looks like an OpenResty PoW challenge page.
pub fn is_challenge(html: &str) -> bool {
    if html.is_empty() {
        return false;
    }
    html.contains("leastFactor") && html.contains("document.cookie") && html.len() < 8000
}

fn eval_term(term: &str) -> Result<u128, String> {
    let mut result: u128 = 1;
    for part in term.split('*') {
        let value: u128 = part
            .parse()
            .map_err(|_| "PoW challenge parameters missing".to_owned())?;
        result = result
            .checked_mul(value)
            .ok_or_else(|| "PoW 参数超出安全整数范围".to_owned())?;
    }
    Ok(result)
}

fn least_factor(n: u128) -> Result<u128, String> {
    if n <= 1 {
        return Ok(n);
    }
    if n.is_multiple_of(2) {
        return Ok(2);
    }
    if n.is_multiple_of(3) {
        return Ok(3);
    }
    if n.is_multiple_of(5) {
        return Ok(5);
    }
    for step in 0..MAX_FACTOR_STEPS {
        let i: u128 = 7 + 30 * u128::from(step);
        if i.saturating_mul(i) > n {
            return Ok(n);
        }
        for d in [0u128, 4, 6, 10, 12, 16, 22, 24] {
            if n.is_multiple_of(i + d) {
                return Ok(i + d);
            }
        }
    }
    Err("PoW 求解超出运算预算".to_owned())
}

/// Solve a PoW JS challenge page and return the `KEY` cookie value.
pub fn solve_challenge(html: &str) -> Result<String, String> {
    let no_comments = COMMENT_RE.replace_all(html, "");
    let compact = WHITESPACE_RE.replace_all(&no_comments, "");

    let Some(p_caps) = P_RE.captures(&compact) else {
        return Err("PoW challenge parameters missing".to_owned());
    };
    let Some(s_caps) = S_RE.captures(&compact) else {
        return Err("PoW challenge parameters missing".to_owned());
    };
    let Some(nonce_caps) = NONCE_RE.captures(&compact) else {
        return Err("PoW challenge parameters missing".to_owned());
    };

    let p_raw: u128 = p_caps[1]
        .parse()
        .map_err(|_| "PoW challenge parameters missing".to_owned())?;
    let s_raw: u128 = s_caps[1]
        .parse()
        .map_err(|_| "PoW challenge parameters missing".to_owned())?;
    let nonce = nonce_caps[1].to_owned();
    let mut p: i128 = i128::try_from(p_raw).map_err(|_| "PoW 参数超出安全整数范围".to_owned())?;

    for captures in BRANCH_RE.captures_iter(&compact) {
        let k: usize = captures[1]
            .parse()
            .map_err(|_| "PoW challenge parameters missing".to_owned())?;
        let bit = if k < 128 { (s_raw >> k) & 1 } else { 0 };
        let (op, term) = if bit == 1 {
            (&captures[2], &captures[3])
        } else {
            (&captures[4], &captures[5])
        };
        let term_value = eval_term(term)?;
        let term_value =
            i128::try_from(term_value).map_err(|_| "PoW 参数超出安全整数范围".to_owned())?;
        p = if op == "+" {
            p.checked_add(term_value)
                .ok_or_else(|| "PoW 参数超出安全整数范围".to_owned())?
        } else {
            p.checked_sub(term_value)
                .ok_or_else(|| "PoW 参数超出安全整数范围".to_owned())?
        };
    }

    if let Some(tail) = TAIL_RE.captures(&compact) {
        let op = &tail[1];
        let term_value = eval_term(&tail[2])?;
        let term_value =
            i128::try_from(term_value).map_err(|_| "PoW 参数超出安全整数范围".to_owned())?;
        p = if op == "+" {
            p.checked_add(term_value)
                .ok_or_else(|| "PoW 参数超出安全整数范围".to_owned())?
        } else {
            p.checked_sub(term_value)
                .ok_or_else(|| "PoW 参数超出安全整数范围".to_owned())?
        };
    }

    if !(1..MAX_SAFE_INTEGER).contains(&p) {
        return Err("PoW 参数超出安全整数范围".to_owned());
    }
    let p_u128 = p as u128;
    let n = least_factor(p_u128)?;
    let quotient = p_u128.checked_div(n).unwrap_or(0);
    if n == 0 || n.checked_mul(quotient) != Some(p_u128) {
        return Err(format!(
            "PoW factorization check failed: {} * {} != {}",
            n, quotient, p_u128
        ));
    }
    Ok(format!("{}*{}:{}:{}:1", n, quotient, s_raw, nonce))
}

/// One parsed `Set-Cookie` header entry.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SetCookieEntry {
    pub name: String,
    pub value: String,
    pub max_age: Option<String>,
    pub expires: Option<String>,
}

/// Parse a single `Set-Cookie` header into one or more cookie entries,
/// mirroring Python's `SimpleCookie.load` handling of semicolon-separated
/// cookie assignments and attributes.
pub fn parse_set_cookie_header_entries(header: &str) -> Vec<SetCookieEntry> {
    let mut entries: Vec<SetCookieEntry> = Vec::new();
    let mut current: Option<SetCookieEntry> = None;
    for raw_part in header.split(';') {
        let part = raw_part.trim();
        if part.is_empty() {
            continue;
        }
        let Some((raw_name, raw_value)) = part.split_once('=') else {
            // Attribute without value (Secure, HttpOnly) or junk; ignored.
            continue;
        };
        let name = raw_name.trim();
        if name.is_empty() {
            continue;
        }
        let raw_value = raw_value.trim();
        let value = raw_value
            .strip_prefix('"')
            .and_then(|inner| inner.strip_suffix('"'))
            .unwrap_or(raw_value)
            .to_owned();
        match name.to_ascii_lowercase().as_str() {
            "max-age" => {
                if let Some(entry) = current.as_mut() {
                    entry.max_age = Some(value);
                }
            }
            "expires" => {
                if let Some(entry) = current.as_mut() {
                    entry.expires = Some(value);
                }
            }
            "path" | "domain" | "samesite" | "priority" | "partitioned" | "comment" | "version" => {
            }
            _ => {
                if let Some(entry) = current.take() {
                    entries.push(entry);
                }
                current = Some(SetCookieEntry {
                    name: name.to_owned(),
                    value,
                    max_age: None,
                    expires: None,
                });
            }
        }
    }
    if let Some(entry) = current {
        entries.push(entry);
    }
    entries
}

/// Parse the first cookie entry from a `Set-Cookie` header.
pub fn parse_set_cookie_header(header: &str) -> Option<SetCookieEntry> {
    parse_set_cookie_header_entries(header).into_iter().next()
}

/// Extract a named cookie value from response `Set-Cookie` headers.
pub fn extract_set_cookie(set_cookie_headers: &[String], name: &str) -> Option<String> {
    for header in set_cookie_headers {
        for entry in parse_set_cookie_header_entries(header) {
            if entry.name == name {
                return Some(entry.value);
            }
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    const SAMPLE: &str = r#"<html><body><script>
var p=100;
var s=5;
/* noise */
if ((s>>0)&1) p+=2*3; else p-=1*1;
if ((s>>1)&1) p+=10; else p-=4;
p+=8; n=leastFactor(p);
document.cookie="KEY="+n+"*"+(p/n)+":"+s+":424242:1";
location.reload(true);
</script></body></html>"#;

    #[test]
    fn detects_and_solves_sample_challenge() {
        assert!(is_challenge(SAMPLE));
        assert!(!is_challenge("<html>normal</html>"));
        assert_eq!(solve_challenge(SAMPLE).unwrap(), "2*55:5:424242:1");
    }

    #[test]
    fn rejects_unsafe_range_and_extracts_cookies() {
        let unsafe_html = r#"<script>var p=9007199254740992; var s=1; p+=0; n=leastFactor(p);
            document.cookie="KEY="+n+"*"+(p/n)+":"+s+":1:1";</script>"#;
        assert!(solve_challenge(unsafe_html).is_err());
        let headers = vec![
            "htjschalref=abc123; Path=/".to_owned(),
            "KEY=1*2:3:4:1; HttpOnly".to_owned(),
        ];
        assert_eq!(
            extract_set_cookie(&headers, "htjschalref").as_deref(),
            Some("abc123")
        );
        assert_eq!(extract_set_cookie(&headers, "missing"), None);
    }
}
