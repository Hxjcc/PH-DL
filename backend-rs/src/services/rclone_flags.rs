//! Safe `rclone_extra_flags` parsing and validation.
//!
//! Semantic port of `backend/app/services/uploader.py::parse_safe_rclone_extra_flags`
//! so `PUT /api/settings` enforces the exact same safety rules as the Python
//! backend.

use std::sync::LazyLock;

use regex::Regex;

const RCLONE_NUMBER: &str = r"[0-9]{1,12}(?:\.[0-9]{1,6})?";
const RCLONE_SIZE: &str =
    r"(?:off|[0-9]{1,12}(?:\.[0-9]{1,6})?(?:[bkmgtpe]|[kmgtpe]i?b|[kmgtpe]i)?)";
const RCLONE_RATE: &str = r"(?:off|[0-9]{1,12}(?:\.[0-9]{1,6})?(?:[bkmgtpe]|[kmgtpe]i?b|[kmgtpe]i)?)(?::(?:off|[0-9]{1,12}(?:\.[0-9]{1,6})?(?:[bkmgtpe]|[kmgtpe]i?b|[kmgtpe]i)?))?";
const RCLONE_RATE_TIME: &str =
    r"(?:(?:Mon|Tue|Wed|Thu|Fri|Sat|Sun)-)?(?:[01][0-9]|2[0-3]):[0-5][0-9]";

const BOOL_FLAGS: &[&str] = &[
    "--use-mmap",
    "--fast-list",
    "--no-gzip-encoding",
    "--disable-http2",
    "--checksum",
    "--size-only",
    "--ignore-existing",
    "--ignore-size",
    "--ignore-times",
    "--update",
    "--no-traverse",
    "--drive-stop-on-upload-limit",
    "--drive-acknowledge-abuse",
    "--drive-use-trash",
    "--drive-server-side-across-configs",
];

const BOOL_VALUES: &[&str] = &["true", "false", "1", "0", "t", "f"];

const SIZE_FLAGS: &[&str] = &[
    "--buffer-size",
    "--multi-thread-cutoff",
    "--drive-chunk-size",
    "--drive-upload-cutoff",
    "--s3-chunk-size",
    "--s3-upload-cutoff",
    "--onedrive-chunk-size",
    "--dropbox-chunk-size",
    "--pikpak-chunk-size",
    "--sftp-chunk-size",
];

const INT_FLAGS: &[&str] = &[
    "--transfers",
    "--checkers",
    "--tpslimit-burst",
    "--low-level-retries",
    "--retries",
    "--multi-thread-streams",
    "--max-backlog",
    "--drive-pacer-burst",
    "--s3-upload-concurrency",
    "--pikpak-upload-concurrency",
    "--webdav-concurrency",
    "--sftp-concurrency",
];

const DURATION_FLAGS: &[&str] = &[
    "--retries-sleep",
    "--timeout",
    "--contimeout",
    "--drive-pacer-min-sleep",
    "--sftp-idle-timeout",
];

static SIZE_RE: LazyLock<Regex> = LazyLock::new(|| anchored(RCLONE_SIZE, true));
static INT_RE: LazyLock<Regex> = LazyLock::new(|| anchored(r"[0-9]{1,9}", false));
static DURATION_RE: LazyLock<Regex> = LazyLock::new(|| {
    anchored(
        &format!(r"(?:0|(?:{RCLONE_NUMBER}(?:ns|us|µs|ms|s|m|h|d|w|M|y))+)"),
        false,
    )
});
static NUMBER_RE: LazyLock<Regex> = LazyLock::new(|| anchored(RCLONE_NUMBER, false));
static BWLIMIT_RE: LazyLock<Regex> = LazyLock::new(|| {
    anchored(
        &format!(
            r"(?:{RCLONE_RATE}|{RCLONE_RATE_TIME},{RCLONE_RATE}(?:\s+{RCLONE_RATE_TIME},{RCLONE_RATE})*)"
        ),
        true,
    )
});
static ORDER_BY_RE: LazyLock<Regex> = LazyLock::new(|| {
    anchored(
        r"(?:name|size|modtime|random)(?:,(?:ascending|descending|mixed(?:,[0-9]{1,3})?))?",
        true,
    )
});
static USER_AGENT_RE: LazyLock<Regex> =
    LazyLock::new(|| anchored(r"[^\x00-\x1f\x7f]{1,512}", false));

fn anchored(pattern: &str, case_insensitive: bool) -> Regex {
    let full = format!(r"\A(?:{pattern})\z");
    if case_insensitive {
        regex::RegexBuilder::new(&full)
            .case_insensitive(true)
            .build()
            .expect("rclone flag regex must compile")
    } else {
        Regex::new(&full).expect("rclone flag regex must compile")
    }
}

/// True when `name` is a supported value-taking rclone tuning flag.
pub fn is_rclone_value_flag(name: &str) -> bool {
    value_pattern(name).is_some()
}

fn value_pattern(name: &str) -> Option<&'static Regex> {
    if SIZE_FLAGS.contains(&name) {
        Some(&SIZE_RE)
    } else if INT_FLAGS.contains(&name) {
        Some(&INT_RE)
    } else if DURATION_FLAGS.contains(&name) {
        Some(&DURATION_RE)
    } else {
        match name {
            "--tpslimit" => Some(&NUMBER_RE),
            "--bwlimit" => Some(&BWLIMIT_RE),
            "--order-by" => Some(&ORDER_BY_RE),
            "--user-agent" => Some(&USER_AGENT_RE),
            _ => None,
        }
    }
}

/// POSIX shell-style splitting matching `shlex.split(raw)`.
fn shell_split(raw: &str) -> Result<Vec<String>, ()> {
    let mut tokens = Vec::new();
    let mut current = String::new();
    let mut in_token = false;
    let mut chars = raw.chars();
    while let Some(ch) = chars.next() {
        match ch {
            c if c.is_whitespace() => {
                if in_token {
                    tokens.push(std::mem::take(&mut current));
                    in_token = false;
                }
            }
            '\'' => {
                in_token = true;
                loop {
                    match chars.next() {
                        Some('\'') => break,
                        Some(c) => current.push(c),
                        None => return Err(()),
                    }
                }
            }
            '"' => {
                in_token = true;
                loop {
                    match chars.next() {
                        Some('"') => break,
                        Some('\\') => match chars.next() {
                            Some('"') => current.push('"'),
                            Some('\\') => current.push('\\'),
                            Some(other) => {
                                current.push('\\');
                                current.push(other);
                            }
                            None => return Err(()),
                        },
                        Some(c) => current.push(c),
                        None => return Err(()),
                    }
                }
            }
            '\\' => match chars.next() {
                Some(c) => {
                    in_token = true;
                    current.push(c);
                }
                None => return Err(()),
            },
            c => {
                in_token = true;
                current.push(c);
            }
        }
    }
    if in_token {
        tokens.push(current);
    }
    Ok(tokens)
}

/// Parse and validate rclone tuning flags.
///
/// Returns the normalized safe flag list. In strict mode any unsupported flag,
/// unsafe value, or malformed quoting is a hard error.
pub fn parse_safe_rclone_extra_flags(
    raw: &str,
    blocked: &[&str],
    strict: bool,
) -> Result<Vec<String>, String> {
    let tokens = match shell_split(raw) {
        Ok(tokens) => tokens,
        Err(()) => {
            if strict {
                return Err("rclone_extra_flags 的引号格式无效".to_owned());
            }
            return Ok(Vec::new());
        }
    };

    let mut safe = Vec::new();
    let mut index = 0usize;
    while index < tokens.len() {
        let token = &tokens[index];
        let (name_raw, has_equals, mut value) = match token.split_once('=') {
            Some((name, value)) => (name, true, value.to_owned()),
            None => (token.as_str(), false, String::new()),
        };
        let name = name_raw.to_lowercase();
        index += 1;

        if BOOL_FLAGS.contains(&name.as_str()) {
            let mut equals = has_equals;
            if !equals
                && index < tokens.len()
                && BOOL_VALUES.contains(&tokens[index].to_lowercase().as_str())
            {
                equals = true;
                value = tokens[index].clone();
                index += 1;
            }
            let value_lower = value.to_lowercase();
            if !blocked.contains(&name.as_str())
                && (!equals || BOOL_VALUES.contains(&value_lower.as_str()))
            {
                if equals {
                    safe.push(format!("{name}={value_lower}"));
                } else {
                    safe.push(name);
                }
                continue;
            }
        } else if let Some(pattern) = value_pattern(&name) {
            let equals = has_equals;
            if !equals && index < tokens.len() && !tokens[index].starts_with('-') {
                value = tokens[index].clone();
                index += 1;
            }
            if !blocked.contains(&name.as_str()) && pattern.is_match(&value) {
                if equals {
                    safe.push(format!("{name}={value}"));
                } else {
                    safe.push(name);
                    safe.push(value);
                }
                continue;
            }
        }

        if strict {
            return Err("rclone_extra_flags 含不受支持的调优选项或参数值".to_owned());
        }
    }
    Ok(safe)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn accepts_valid_tuning_flags_and_preserves_formatting() {
        let raw = "--buffer-size 16Mi --use-mmap false --bwlimit \"08:00,5M 20:00,off\" --drive-pacer-min-sleep=100ms";
        let parsed = parse_safe_rclone_extra_flags(raw, &[], true).expect("valid flags");
        assert_eq!(
            parsed,
            vec![
                "--buffer-size",
                "16Mi",
                "--use-mmap=false",
                "--bwlimit",
                "08:00,5M 20:00,off",
                "--drive-pacer-min-sleep=100ms",
            ]
        );
        assert_eq!(
            parse_safe_rclone_extra_flags(
                "--s3-chunk-size=32Mi --onedrive-chunk-size 60M --config=/etc/shadow --password-command echo positional",
                &[],
                false,
            )
            .unwrap(),
            vec!["--s3-chunk-size=32Mi", "--onedrive-chunk-size", "60M"]
        );
    }

    #[test]
    fn rejects_unsafe_or_unknown_values_in_strict_mode() {
        for invalid in [
            "--sftp-ssh=unsupported",
            "--unknown-option=true",
            "--buffer-size=soon",
            "--transfers 2 stray",
            "--config=/etc/shadow",
            "--rc",
        ] {
            let err = parse_safe_rclone_extra_flags(invalid, &[], true)
                .expect_err("must reject unsafe flags");
            assert!(err.contains("rclone_extra_flags"), "err={err}");
        }
        assert_eq!(
            parse_safe_rclone_extra_flags("\"unterminated", &[], true).unwrap_err(),
            "rclone_extra_flags 的引号格式无效"
        );
        assert_eq!(
            parse_safe_rclone_extra_flags("--buffer-size=soon", &[], false).unwrap(),
            Vec::<String>::new()
        );
    }

    #[test]
    fn blocked_flags_are_omitted() {
        let parsed = parse_safe_rclone_extra_flags(
            "--buffer-size=16Mi --use-mmap",
            &["--buffer-size"],
            true,
        )
        .expect_err("blocked flag is rejected in strict mode");
        assert!(parsed.contains("rclone_extra_flags"));
        let parsed = parse_safe_rclone_extra_flags(
            "--buffer-size=16Mi --use-mmap",
            &["--buffer-size"],
            false,
        )
        .unwrap();
        assert_eq!(parsed, vec!["--use-mmap"]);
    }
}
