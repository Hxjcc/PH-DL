//! Page/spec parsers shared by target and job input validation.
//!
//! Ports `parse_page_specs` and `parse_page_video_specs` from
//! `backend/app/parsers/list_scanner.py`.

use std::collections::{BTreeMap, BTreeSet};

use regex::Regex;
use std::sync::LazyLock;

const MAX_SCOPE: i64 = 10_000;

static POSITION_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"\A([0-9]{1,5})(?:\s*-\s*([0-9]{1,5}))?\z")
        .expect("position spec regex must compile")
});
static PAGE_NUMBER_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"\A[0-9]{1,5}\z").expect("page number regex must compile"));

fn parse_positions(spec: &str) -> Result<BTreeSet<i64>, String> {
    let mut positions = BTreeSet::new();
    for part in spec.split(',') {
        let part = part.trim();
        let Some(captures) = POSITION_RE.captures(part) else {
            return Err("页码或序号格式无效，应为 1,3-5".to_owned());
        };
        let start: i64 = captures[1].parse().unwrap_or(0);
        let end: i64 = captures
            .get(2)
            .and_then(|m| m.as_str().parse().ok())
            .unwrap_or(start);
        if !(1 <= start && start <= end && end <= MAX_SCOPE) {
            return Err(format!("页码或序号必须介于 1 和 {MAX_SCOPE} 之间"));
        }
        positions.extend(start..=end);
    }
    Ok(positions)
}

/// Parse `"1,3-5"` / `"all"` into sorted page numbers (`None` means natural scan).
pub fn parse_page_specs(spec: Option<&str>) -> Result<Option<Vec<i64>>, String> {
    let Some(raw) = spec else {
        return Ok(None);
    };
    if raw.trim().is_empty() {
        return Ok(None);
    }
    let cleaned = raw.trim().to_lowercase();
    if cleaned == "all" {
        return Ok(None);
    }
    let positions = parse_positions(&cleaned)?;
    Ok(Some(positions.into_iter().collect()))
}

/// Parse specs like `"1-1,3,5-7;2-1"` into `{page_num: {0-based indices}}`.
pub fn parse_page_video_specs(
    spec: Option<&str>,
) -> Result<Option<BTreeMap<i64, BTreeSet<i64>>>, String> {
    let Some(raw) = spec else {
        return Ok(None);
    };
    if raw.trim().is_empty() {
        return Ok(None);
    }
    let mut result: BTreeMap<i64, BTreeSet<i64>> = BTreeMap::new();
    for page_spec in raw.split(';') {
        let page_spec = page_spec.trim();
        let Some((page_raw, idx_spec)) = page_spec.split_once('-') else {
            return Err("指定视频格式无效，应为 页码-序号，例如 2-1,3-5".to_owned());
        };
        let page_trimmed = page_raw.trim();
        if !PAGE_NUMBER_RE.is_match(page_trimmed) {
            return Err(format!("页码必须介于 1 和 {MAX_SCOPE} 之间"));
        }
        let page_num: i64 = page_trimmed.parse().unwrap_or(0);
        if !(1..=MAX_SCOPE).contains(&page_num) {
            return Err(format!("页码必须介于 1 和 {MAX_SCOPE} 之间"));
        }
        let positions = parse_positions(idx_spec)?;
        let entry = result.entry(page_num).or_default();
        for idx in positions {
            entry.insert(idx - 1);
        }
        let total: usize = result.values().map(BTreeSet::len).sum();
        if total as i64 > MAX_SCOPE {
            return Err(format!("一次最多指定 {MAX_SCOPE} 个视频位置"));
        }
    }
    Ok(Some(result))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_page_specs() {
        assert_eq!(parse_page_specs(None).unwrap(), None);
        assert_eq!(parse_page_specs(Some("  ")).unwrap(), None);
        assert_eq!(parse_page_specs(Some("ALL")).unwrap(), None);
        assert_eq!(
            parse_page_specs(Some("3-5, 1")).unwrap(),
            Some(vec![1, 3, 4, 5])
        );
        assert_eq!(
            parse_page_specs(Some("abc")).unwrap_err(),
            "页码或序号格式无效，应为 1,3-5"
        );
        assert_eq!(
            parse_page_specs(Some("0")).unwrap_err(),
            "页码或序号必须介于 1 和 10000 之间"
        );
        assert_eq!(
            parse_page_specs(Some("5-3")).unwrap_err(),
            "页码或序号必须介于 1 和 10000 之间"
        );
    }

    #[test]
    fn parses_page_video_specs() {
        let parsed = parse_page_video_specs(Some("1-1,3-4;2-2"))
            .unwrap()
            .unwrap();
        assert_eq!(parsed[&1], BTreeSet::from([0, 2, 3]));
        assert_eq!(parsed[&2], BTreeSet::from([1]));
        assert_eq!(
            parse_page_video_specs(Some("1")).unwrap_err(),
            "指定视频格式无效，应为 页码-序号，例如 2-1,3-5"
        );
        assert_eq!(
            parse_page_video_specs(Some("0-1")).unwrap_err(),
            "页码必须介于 1 和 10000 之间"
        );
    }
}
