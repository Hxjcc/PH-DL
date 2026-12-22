//! xHamster list-page parsing and pagination scanner.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use rand::Rng;
use regex::Regex;
use serde_json::{Map, Value};
use std::sync::LazyLock;

use crate::parsers::client::{FetchOptions, PowFetchResult, TaskHttpContext, TaskHttpError};
use crate::parsers::list_scanner::{parse_page_specs, parse_page_video_specs};
use crate::parsers::pornhub::list_scanner::{
    ListedVideo, OnPageProgressCallback, ScanListOptions, VideoCard,
};
use crate::parsers::pornhub::target::SubscribeAction;
use crate::parsers::pornhub::video::{truthy_value_string, value_is_truthy};
use crate::parsers::urls::is_site_url;
use crate::parsers::util::{url_path, urljoin};
use crate::parsers::xhamster::profile::resolve_xhamster_linked_creator;
use crate::parsers::xhamster::subscriptions::extract_xhamster_subscribe_action;
use crate::parsers::xhamster::url::{
    XH_ORIGIN, build_xhamster_list_url, build_xhamster_short_page_url,
    build_xhamster_shorts_list_url, build_xhamster_video_page_url, extract_xhamster_viewkey,
    is_xhamster_shorts_list_url, parse_xhamster_target_from_url,
};
use crate::parsers::xhamster::video::{
    extract_profile_meta_from_initials, extract_xhamster_initials, timestamp_to_ymd, xh_headers,
};

static XH_USER_SHORTS_NAV_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r#"(?is)<a\b[^>]*\bhref=["']([^"']*/users/[^"'/]+/shorts)["'][^>]*>(.*?)</a>"#)
        .expect("user shorts nav regex")
});
static XH_NAV_COUNT_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(
        r#"(?i)<span\b[^>]*\bclass=["'][^"']*\bvalue\b[^"']*["'][^>]*>\s*([^<]+?)\s*</span>"#,
    )
    .expect("nav count regex")
});
static TRAILING_PAGE_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"/\d+$").expect("trailing page regex"));
/// Consecutive pages without a single new video tolerated before a natural
/// scan is aborted as incomplete (protects against upstream looping on the
/// same page while still consuming middle duplicates).
const XH_DUPLICATE_PAGE_LIMIT: i64 = 3;

#[derive(Debug, Clone, Default)]
pub struct XhPageData {
    pub items: Option<Vec<VideoCard>>,
    pub avatar_url: String,
    pub display_name: String,
    pub max_pages: Option<i64>,
    pub bound_user: Option<(String, String)>,
    pub subscribe_action: Option<SubscribeAction>,
    pub shorts_listing_url: Option<String>,
    pub inline_shorts: Vec<VideoCard>,
    pub skipped_locked: usize,
}

#[derive(Debug, Clone, Default)]
pub struct ThumbSelection {
    pub positions: BTreeSet<i64>,
    pub slots: Vec<i64>,
    pub total: i64,
}

fn read_int(value: Option<&Value>) -> Option<i64> {
    match value {
        None | Some(Value::Null) | Some(Value::Bool(_)) => None,
        Some(Value::Number(number)) => number.as_i64().filter(|value| *value > 0),
        Some(Value::String(text)) => {
            let trimmed = text.trim();
            if !trimmed.is_empty() && trimmed.bytes().all(|b| b.is_ascii_digit()) {
                trimmed.parse::<i64>().ok().filter(|value| *value > 0)
            } else {
                None
            }
        }
        _ => None,
    }
}

fn as_thumb_list(value: Option<&Value>) -> Vec<Map<String, Value>> {
    let Some(value) = value else {
        return Vec::new();
    };
    match value {
        Value::Array(items) => items
            .iter()
            .filter_map(|item| item.as_object().cloned())
            .collect(),
        Value::Object(map) => {
            for key in ["videoThumbProps", "videos", "items", "models", "collection"] {
                if let Some(sub) = map.get(key) {
                    if let Value::Array(items) = sub {
                        return items
                            .iter()
                            .filter_map(|item| item.as_object().cloned())
                            .collect();
                    }
                    if let Value::Object(_) = sub {
                        let nested = as_thumb_list(Some(sub));
                        if !nested.is_empty() {
                            return nested;
                        }
                    }
                }
            }
            Vec::new()
        }
        _ => Vec::new(),
    }
}

/// Locate the primary video thumb list and optional max page number in
/// `window.initials`.
pub fn extract_video_thumb_list_from_initials(
    initials: &Map<String, Value>,
    target_type: Option<&str>,
    is_shorts_list: bool,
) -> (Vec<Map<String, Value>>, Option<i64>) {
    let norm_type = target_type.unwrap_or("").trim().to_lowercase();
    let mut max_pages: Option<i64> = None;
    for key in ["maxVideoPages", "maxPages"] {
        if let Some(value) = read_int(initials.get(key)) {
            max_pages = Some(value);
            break;
        }
    }
    if max_pages.is_none() {
        let moments_comp = initials.get("momentsComponent").and_then(Value::as_object);
        let mut pagination_sources: Vec<Option<&Value>> = Vec::new();
        if is_shorts_list {
            if let Some(moments) = moments_comp {
                pagination_sources.push(moments.get("pagination"));
            }
        } else {
            pagination_sources.push(None);
        }
        pagination_sources.push(initials.get("paginationComponent"));
        pagination_sources.push(initials.get("paginationProps"));
        pagination_sources.push(initials.get("pagination"));
        pagination_sources.push(initials.get("favoritesVideoPaging"));
        for comp in pagination_sources {
            if let Some(comp) = comp.and_then(Value::as_object) {
                for pkey in ["lastPageNumber", "maxPages", "maxPage", "lastPage"] {
                    if let Some(value) = read_int(comp.get(pkey)) {
                        max_pages = Some(value);
                        break;
                    }
                }
            }
            if max_pages.is_some() {
                break;
            }
        }
    }

    if is_shorts_list {
        if let Some(moments) = initials.get("momentsComponent").and_then(Value::as_object) {
            let value = moments
                .get("videoListProps")
                .filter(|value| value_is_truthy(Some(value)))
                .cloned();
            let items = if let Some(value) = value {
                as_thumb_list(Some(&value))
            } else {
                as_thumb_list(Some(&Value::Object(moments.clone())))
            };
            if max_pages.is_none()
                && !items.is_empty()
                && moments.get("pagination").is_none_or(Value::is_null)
            {
                max_pages = Some(1);
            }
            return (items, max_pages);
        }
        for key in ["videoListComponent", "userVideoListComponent", "layoutPage"] {
            let items = as_thumb_list(initials.get(key));
            if !items.is_empty() {
                return (items, max_pages);
            }
        }
        return (Vec::new(), max_pages);
    }
    if norm_type == "favorites" {
        for key in [
            "favoritesVideoCollection",
            "favoriteVideos",
            "videoListComponent",
            "layoutPage",
        ] {
            let items = as_thumb_list(initials.get(key));
            if !items.is_empty() {
                return (items, max_pages);
            }
        }
        return (Vec::new(), max_pages);
    }
    if matches!(norm_type.as_str(), "user" | "users") {
        for key in ["videoListComponent", "userVideoListComponent", "layoutPage"] {
            let items = as_thumb_list(initials.get(key));
            if !items.is_empty() {
                return (items, max_pages);
            }
        }
        return (Vec::new(), max_pages);
    }
    let trending = initials
        .get("trendingVideoSectionComponent")
        .and_then(Value::as_object)
        .and_then(|map| map.get("videoListProps"));
    let newest = initials
        .get("newestVideoSectionComponent")
        .and_then(Value::as_object)
        .and_then(|map| map.get("videoListProps"));
    let publisher = initials
        .get("publisherVideoSectionComponent")
        .and_then(Value::as_object)
        .and_then(|map| map.get("videoListProps"));
    let layout_page = initials.get("layoutPage").and_then(Value::as_object);
    let layout_props = layout_page.and_then(|map| map.get("videoListProps"));
    let candidates: Vec<Option<&Value>> = vec![
        trending,
        newest,
        publisher,
        layout_props,
        initials.get("layoutPage"),
        initials.get("videoListComponent"),
        initials.get("channelVideoListComponent"),
    ];
    for candidate in candidates {
        let items = as_thumb_list(candidate);
        if !items.is_empty() {
            return (items, max_pages);
        }
    }
    (Vec::new(), max_pages)
}

fn is_thumb_unavailable(item: &Map<String, Value>) -> bool {
    let icon = truthy_value_string(item.get("icon")).trim().to_lowercase();
    if icon == "lock" || icon == "private" {
        return true;
    }
    item.get("isPrivate") == Some(&Value::Bool(true))
        || item.get("isLocked") == Some(&Value::Bool(true))
}

pub fn parse_xhamster_thumb_items_with_stats(
    raw_thumbs: &[Map<String, Value>],
    is_shorts_list: bool,
    selection: Option<&mut ThumbSelection>,
) -> (Vec<VideoCard>, usize) {
    let mut results: Vec<VideoCard> = Vec::new();
    let mut seen_vkeys: BTreeSet<String> = BTreeSet::new();
    let mut skipped_locked = 0usize;
    if let Some(selection) = selection.as_deref() {
        let _ = selection;
    }
    let mut selection = selection;
    if let Some(inner) = selection.as_deref_mut() {
        inner.total = raw_thumbs.len() as i64;
    }
    for (index, item) in raw_thumbs.iter().enumerate() {
        if let Some(inner) = selection.as_deref()
            && !inner.positions.contains(&(index as i64))
        {
            continue;
        }
        if is_thumb_unavailable(item) {
            skipped_locked += 1;
            continue;
        }
        let mut page_url = {
            let primary = truthy_value_string(item.get("pageURL"));
            if !primary.is_empty() {
                primary.trim().to_owned()
            } else {
                truthy_value_string(item.get("url")).trim().to_owned()
            }
        };
        if page_url.starts_with('/') {
            page_url = urljoin(XH_ORIGIN, &page_url);
            if url::Url::parse(&page_url).is_err() {
                page_url.clear();
            }
        }
        let mut vkey = extract_xhamster_viewkey(Some(&page_url));
        if vkey.is_none() {
            let id_slug = truthy_value_string(item.get("idHashSlug"))
                .trim()
                .to_owned();
            if !id_slug.is_empty() {
                vkey = Some(id_slug);
            } else if let Some(id) = item.get("id")
                && value_is_truthy(Some(id))
            {
                vkey = Some(format!("xh_{}", truthy_value_string(Some(id))));
            }
        }
        let Some(vkey) = vkey.filter(|value| !value.is_empty()) else {
            continue;
        };
        if seen_vkeys.contains(&vkey) {
            continue;
        }
        if !is_site_url(&page_url, "xhamster", false)
            || extract_xhamster_viewkey(Some(&page_url)).as_deref() != Some(vkey.as_str())
        {
            page_url = if is_shorts_list {
                build_xhamster_short_page_url(&vkey)
            } else {
                build_xhamster_video_page_url(&vkey)
            };
        }
        let raw_title = truthy_value_string(item.get("title"));
        let title_trimmed = raw_title.trim();
        let mut title = if title_trimmed.is_empty() {
            String::new()
        } else {
            html_escape::decode_html_entities(title_trimmed).into_owned()
        };
        if title.is_empty() {
            title = format!("未知标题_{vkey}");
        }
        let published_at = timestamp_to_ymd(item.get("created"));
        let duration_seconds = match item.get("duration") {
            Some(Value::Number(number)) => {
                if let Some(int) = number.as_i64() {
                    int.max(0)
                } else if let Some(float) = number.as_f64() {
                    if float.is_finite() {
                        (float as i64).max(0)
                    } else {
                        0
                    }
                } else {
                    0
                }
            }
            _ => 0,
        };
        seen_vkeys.insert(vkey.clone());
        if let Some(inner) = selection.as_deref_mut() {
            inner.slots.push(index as i64 + 1);
        }
        results.push((vkey, page_url, title, published_at, duration_seconds));
    }
    (results, skipped_locked)
}

fn extract_shorts_discovery_from_initials(
    initials: &Map<String, Value>,
) -> (Option<String>, Vec<VideoCard>) {
    let Some(mlc) = initials
        .get("momentsListComponent")
        .and_then(Value::as_object)
    else {
        return (None, Vec::new());
    };
    let mut raw_listing = truthy_value_string(mlc.get("listingUrl")).trim().to_owned();
    if raw_listing.starts_with('/') {
        raw_listing = urljoin(XH_ORIGIN, &raw_listing);
        if url::Url::parse(&raw_listing).is_err() {
            raw_listing.clear();
        }
    }
    let listing_url = if is_xhamster_shorts_list_url(Some(&raw_listing)) {
        Some(raw_listing)
    } else {
        None
    };
    let inline_cards = if let Some(Value::Array(raw_inline)) = mlc.get("videoThumbProps") {
        if raw_inline.is_empty() {
            Vec::new()
        } else {
            let thumbs: Vec<Map<String, Value>> = raw_inline
                .iter()
                .filter_map(|item| item.as_object().cloned())
                .collect();
            parse_xhamster_thumb_items_with_stats(&thumbs, true, None).0
        }
    } else {
        Vec::new()
    };
    if listing_url.is_none() && inline_cards.is_empty() {
        return (None, Vec::new());
    }
    (listing_url, inline_cards)
}

pub fn extract_user_shorts_url_from_html(html: &str) -> Option<String> {
    if !html.to_lowercase().contains("/shorts") {
        return None;
    }
    for capture in XH_USER_SHORTS_NAV_RE.captures_iter(html) {
        let decoded = html_escape::decode_html_entities(&capture[1]);
        let mut href = decoded.trim().to_owned();
        if href.starts_with('/') {
            href = urljoin(XH_ORIGIN, &href);
            if url::Url::parse(&href).is_err() {
                continue;
            }
        }
        if !is_xhamster_shorts_list_url(Some(&href)) {
            continue;
        }
        let inner = capture.get(2).map(|m| m.as_str()).unwrap_or("");
        if let Some(count_capture) = XH_NAV_COUNT_RE.captures(inner) {
            let raw_cnt: String = count_capture[1]
                .chars()
                .filter(|ch| !ch.is_whitespace() && *ch != ',')
                .collect();
            if raw_cnt == "0" {
                continue;
            }
        }
        return Some(href);
    }
    None
}

fn extract_bound_user_from_initials(initials: &Map<String, Value>) -> Option<(String, String)> {
    let info = initials.get("infoComponent").and_then(Value::as_object)?;
    let mut candidate_urls: Vec<String> = Vec::new();
    if let Some(display_user) = info.get("displayUserModel").and_then(Value::as_object) {
        let url = {
            let primary = truthy_value_string(display_user.get("pageURL"));
            if !primary.is_empty() {
                primary
            } else {
                truthy_value_string(display_user.get("url"))
            }
        };
        candidate_urls.push(url);
    }
    if let Some(urls_map) = info.get("urls").and_then(Value::as_object) {
        candidate_urls.push(truthy_value_string(urls_map.get("pornstarUrl")));
    }
    for raw_url in candidate_urls {
        let trimmed = raw_url.trim();
        if trimmed.is_empty() {
            continue;
        }
        if let Some((target_type, slug)) = parse_xhamster_target_from_url(trimmed)
            && target_type == "users"
            && !slug.is_empty()
        {
            return Some((
                slug.clone(),
                build_xhamster_list_url(Some(&slug), "users", 1),
            ));
        }
    }
    None
}

pub fn extract_xhamster_page_data_full(
    html: &str,
    target_type: Option<&str>,
    is_shorts_list: bool,
    selection: Option<&mut ThumbSelection>,
) -> XhPageData {
    let Some(initials) = extract_xhamster_initials(html) else {
        return XhPageData::default();
    };
    let (avatar_url, display_name) = extract_profile_meta_from_initials(&initials, target_type);
    let (raw_thumbs, max_pages) =
        extract_video_thumb_list_from_initials(&initials, target_type, is_shorts_list);
    let bound_user = extract_bound_user_from_initials(&initials);
    let subscribe_action = extract_xhamster_subscribe_action(Some(&initials));
    let (shorts_listing_url, inline_shorts) = if is_shorts_list {
        (None, Vec::new())
    } else {
        let (mut listing, inline) = extract_shorts_discovery_from_initials(&initials);
        if listing.is_none() {
            listing = extract_user_shorts_url_from_html(html);
        }
        (listing, inline)
    };
    let (items, skipped_locked) =
        parse_xhamster_thumb_items_with_stats(&raw_thumbs, is_shorts_list, selection);
    XhPageData {
        items: Some(items),
        avatar_url,
        display_name,
        max_pages,
        bound_user,
        subscribe_action,
        shorts_listing_url,
        inline_shorts,
        skipped_locked,
    }
}

pub fn extract_xhamster_video_cards(
    html: &str,
    target_type: Option<&str>,
    is_shorts_list: bool,
) -> (Vec<VideoCard>, String, String, Option<i64>) {
    let data = extract_xhamster_page_data_full(html, target_type, is_shorts_list, None);
    (
        data.items.unwrap_or_default(),
        data.avatar_url,
        data.display_name,
        data.max_pages,
    )
}

#[allow(clippy::type_complexity)]
pub fn extract_xhamster_page_data(
    html: &str,
    target_type: Option<&str>,
) -> (
    Option<Vec<VideoCard>>,
    String,
    String,
    Option<i64>,
    Option<(String, String)>,
    Option<SubscribeAction>,
) {
    let data = extract_xhamster_page_data_full(html, target_type, false, None);
    (
        data.items,
        data.avatar_url,
        data.display_name,
        data.max_pages,
        data.bound_user,
        data.subscribe_action,
    )
}

fn build_xhamster_paged_url(initial_url: &str, target_type: Option<&str>, page_num: i64) -> String {
    let page = page_num.max(1);
    if page <= 1 {
        return initial_url.to_owned();
    }
    let Ok(mut parsed) = url::Url::parse(initial_url) else {
        return initial_url.to_owned();
    };
    let path = parsed.path().trim_end_matches('/').to_owned();
    let norm_type = target_type.unwrap_or("").trim().to_lowercase();
    if norm_type == "favorites" || path.to_lowercase().contains("/my/favorites") {
        let mut pairs: Vec<(String, String)> = parsed
            .query_pairs()
            .map(|(key, value)| (key.into_owned(), value.into_owned()))
            .collect();
        let mut replaced = false;
        for (key, value) in &mut pairs {
            if key == "page" {
                *value = page.to_string();
                replaced = true;
                break;
            }
        }
        if !replaced {
            pairs.push(("page".to_owned(), page.to_string()));
        }
        let query = crate::parsers::util::urlencode(pairs);
        parsed.set_query(Some(&query));
        return parsed.to_string();
    }
    let clean_path = TRAILING_PAGE_RE.replace(&path, "");
    parsed.set_path(&format!("{clean_path}/{page}"));
    parsed.to_string()
}

fn is_xhamster_off_target(initial_url: &str, final_url: &str, target_type: Option<&str>) -> bool {
    if initial_url.is_empty() || final_url.is_empty() {
        return false;
    }
    let fin_path = url_path(final_url).trim_matches('/').to_lowercase();
    if fin_path.is_empty() {
        return true;
    }
    let norm_type = target_type.unwrap_or("").trim().to_lowercase();
    if norm_type == "favorites" {
        return !fin_path.starts_with("my/favorites");
    }
    if is_xhamster_shorts_list_url(Some(initial_url))
        && !is_xhamster_shorts_list_url(Some(final_url))
    {
        return true;
    }
    parse_xhamster_target_from_url(final_url).is_none()
}

fn union_seen(a: &BTreeSet<String>, b: &BTreeSet<String>) -> BTreeSet<String> {
    a.union(b).cloned().collect()
}

pub async fn scan_xhamster_list_pages(
    ctx: &TaskHttpContext,
    initial_url: &str,
    options: &ScanListOptions,
) -> Vec<ListedVideo> {
    // Track every error reported by this scan (including bound-user / shorts
    // sub-scans, which clone these options) so `known_pages` is only refreshed
    // by a clean, complete scan.
    let scan_had_error = Arc::new(AtomicBool::new(false));
    let mut effective_options = options.clone();
    effective_options.on_error = {
        let inner = options.on_error.clone();
        let flag = scan_had_error.clone();
        Some(Arc::new(move |message: String| {
            flag.store(true, Ordering::SeqCst);
            if let Some(inner) = &inner {
                inner(message);
            }
        }))
    };
    let options = &effective_options;

    let mut include_bound_user = options.include_bound_user;
    let mut include_shorts = options.include_shorts;
    let is_shorts_list = is_xhamster_shorts_list_url(Some(initial_url));
    if is_shorts_list {
        include_bound_user = false;
        include_shorts = false;
    }
    let specific_map: BTreeMap<i64, BTreeSet<i64>> = if options.catch_up {
        BTreeMap::new()
    } else {
        parse_page_video_specs(options.videos_spec.as_deref())
            .ok()
            .flatten()
            .unwrap_or_default()
    };
    let explicit_pages: Option<Vec<i64>> = if options.catch_up {
        None
    } else if !specific_map.is_empty() {
        Some(specific_map.keys().copied().collect())
    } else {
        parse_page_specs(options.pages_spec.as_deref())
            .ok()
            .flatten()
    };
    let is_natural = explicit_pages.is_none();
    let mut explicit_remaining: Vec<i64> = explicit_pages.unwrap_or_default();
    let mut next_natural_page: i64 = 1;
    let prefetch_size = options.page_concurrency.max(1);

    let mut collected: Vec<ListedVideo> = Vec::new();
    let mut seen_all_vkeys: BTreeSet<String> = BTreeSet::new();
    let external_seen: BTreeSet<String> = options.already_seen_vkeys.clone().unwrap_or_default();
    let skip_set: BTreeSet<String> = options.skip_vkeys.clone().unwrap_or_default();
    let mut pages_scanned = 0usize;
    let mut end_reached = false;
    let mut any_batch_failed = false;
    let mut highest_valid_page: i64 = 0;
    let mut trusted_end = false;
    let mut consecutive_duplicate_pages: i64 = 0;
    let hint_pages = options.known_pages_hint.filter(|&p| p > 0);
    let mut profile_found = false;
    let mut canonical_notified = false;
    let mut subscribe_notified = false;
    let mut active_list_url = initial_url.to_owned();
    let mut effective_target_type = options
        .target_type
        .as_ref()
        .map(|value| value.trim().to_lowercase());
    let mut effective_profile_username = options.profile_username.clone();
    let mut known_max_pages: Option<i64> = None;
    let mut bound_user_info: Option<(String, String)> = None;
    let mut discovered_shorts_url: Option<String> = None;
    let mut discovered_inline_shorts: Vec<VideoCard> = Vec::new();
    let mut any_page_succeeded = false;
    let mut consecutive_locked_only_pages = 0i64;
    let reported_pages: Arc<Mutex<i64>> = Arc::new(Mutex::new(0));

    let report_error = |page: i64, reason: &str| {
        let message = format!("[xHamster 扫描] 列表第 {page} 页: {reason}");
        ctx.emit("WARNING", &message);
        if let Some(callback) = &options.on_error {
            callback(message);
        }
    };

    while !end_reached && !ctx.is_cancelled() {
        let batch_pages: Vec<i64> = if !explicit_remaining.is_empty() || !is_natural {
            if explicit_remaining.is_empty() {
                break;
            }
            let take = prefetch_size.min(explicit_remaining.len());
            explicit_remaining.drain(..take).collect()
        } else {
            if known_max_pages.is_some_and(|max| next_natural_page > max) {
                trusted_end = true;
                break;
            }
            let batch_size = if next_natural_page == 1 {
                1
            } else if let Some(max) = known_max_pages {
                let remaining_pages = (max - next_natural_page + 1).max(1);
                (prefetch_size as i64).min(remaining_pages).max(1) as usize
            } else if let Some(hint) = hint_pages {
                if next_natural_page <= hint {
                    ((hint - next_natural_page + 1) as usize).min(prefetch_size)
                } else {
                    prefetch_size.min(2)
                }
            } else {
                prefetch_size
            };
            let pages: Vec<i64> =
                (next_natural_page..next_natural_page + batch_size as i64).collect();
            next_natural_page += pages.len() as i64;
            pages
        };
        if pages_scanned > 0 && options.delay_max > 0.0 && !ctx.is_cancelled() {
            let low = options.delay_min.max(0.0);
            let high = options.delay_min.max(options.delay_max);
            let delay = rand::thread_rng().gen_range(low..=high);
            if !ctx.sleep_or_cancel(Duration::from_secs_f64(delay)).await {
                break;
            }
        }

        let active_url_snapshot = active_list_url.clone();
        let target_type_snapshot = effective_target_type.clone();
        let timeout = options.timeout;
        let first_pages = options.xh_first_pages.clone();
        let page_results: Vec<(i64, String, Result<PowFetchResult, TaskHttpError>)> =
            futures_util::future::join_all(batch_pages.into_iter().map(|page_num| {
                let active_url = active_url_snapshot.clone();
                let target_type = target_type_snapshot.clone();
                let first_pages = first_pages.clone();
                async move {
                    let page_url =
                        build_xhamster_paged_url(&active_url, target_type.as_deref(), page_num);
                    if page_num == 1
                        && !is_shorts_list
                        && let Some(first_pages) = &first_pages
                        && let Some(cached) = first_pages.take(&page_url)
                    {
                        ctx.emit(
                            "INFO",
                            &format!("[xHamster 扫描] 复用自动识别时获取的列表首页: {page_url}"),
                        );
                        return (page_num, page_url, Ok(cached));
                    }
                    ctx.emit(
                        "INFO",
                        &format!("[xHamster 扫描] 正在扫描列表第 {page_num} 页: {page_url}"),
                    );
                    let fetch_options = FetchOptions::get()
                        .headers(xh_headers(""))
                        .timeout_secs(timeout.max(5.0))
                        .log_label(format!("xHamster 列表第 {page_num} 页"));
                    let result = ctx.fetch_with_pow(&page_url, fetch_options).await;
                    (page_num, page_url, result)
                }
            }))
            .await;

        let mut batch_failed = false;
        for (current_page, page_url, result) in page_results {
            if ctx.is_cancelled() {
                end_reached = true;
                break;
            }
            pages_scanned += 1;
            let response = match result {
                Ok(response) => response,
                Err(err) => {
                    if !err.is_cancelled() {
                        report_error(current_page, &err.message());
                        batch_failed = true;
                    }
                    continue;
                }
            };
            if response.status_code == 404 && current_page > 1 && is_natural {
                ctx.emit(
                    "INFO",
                    &format!("[xHamster 扫描] 第 {current_page} 页返回 404，已到达末页。"),
                );
                trusted_end = true;
                end_reached = true;
                break;
            }
            if response.status_code >= 400 {
                report_error(current_page, &format!("HTTP {}", response.status_code));
                batch_failed = true;
                continue;
            }
            let final_path = url_path(&response.final_url);
            if final_path.to_lowercase().contains("/login") {
                report_error(current_page, "xHamster Cookie 未登录或已失效，请重新配置");
                batch_failed = true;
                end_reached = true;
                break;
            }
            if is_xhamster_off_target(
                initial_url,
                &response.final_url,
                effective_target_type.as_deref(),
            ) {
                if current_page > 1 && is_natural {
                    ctx.emit(
                        "INFO",
                        &format!(
                            "[xHamster 扫描] 第 {current_page} 页重定向至非目标页面 {}，判定为末页。",
                            response.final_url
                        ),
                    );
                    trusted_end = true;
                    end_reached = true;
                    break;
                }
                let display_path = if final_path.is_empty() {
                    "/"
                } else {
                    final_path.as_str()
                };
                report_error(
                    current_page,
                    &format!("页面重定向至 {display_path}，目标可能已不存在或已变更"),
                );
                batch_failed = true;
                if is_natural {
                    end_reached = true;
                    break;
                }
                continue;
            }
            if !canonical_notified
                && effective_target_type.as_deref().unwrap_or("") != "favorites"
                && let Some((canon_type, canon_user)) =
                    parse_xhamster_target_from_url(&response.final_url)
                && matches!(
                    canon_type.as_str(),
                    "creator" | "pornstar" | "users" | "channel"
                )
            {
                canonical_notified = true;
                let req_type = effective_target_type
                    .as_deref()
                    .unwrap_or("")
                    .trim()
                    .to_lowercase();
                let req_user = effective_profile_username
                    .as_deref()
                    .unwrap_or("")
                    .trim()
                    .to_owned();
                let user_changed = !req_user.is_empty()
                    && req_user != "_currentUser_"
                    && canon_user.to_lowercase() != req_user.to_lowercase();
                let type_changed = !req_type.is_empty() && canon_type != req_type;
                if user_changed || type_changed {
                    effective_target_type = Some(canon_type.clone());
                    effective_profile_username = Some(canon_user.clone());
                    active_list_url = if is_shorts_list {
                        build_xhamster_shorts_list_url(Some(&canon_user), &canon_type, 1)
                    } else {
                        build_xhamster_list_url(Some(&canon_user), &canon_type, 1)
                    };
                    if let Some(callback) = &options.on_canonical_target {
                        callback(canon_type, canon_user).await;
                    }
                }
            }
            let mut selection = if !specific_map.is_empty() {
                Some(ThumbSelection {
                    positions: specific_map.get(&current_page).cloned().unwrap_or_default(),
                    slots: Vec::new(),
                    total: 0,
                })
            } else {
                None
            };
            let parsed = extract_xhamster_page_data_full(
                &response.text,
                effective_target_type.as_deref(),
                is_shorts_list,
                selection.as_mut(),
            );
            let referer = if response.final_url.is_empty() {
                page_url
            } else {
                response.final_url.clone()
            };
            let Some(raw_items) = parsed.items else {
                report_error(current_page, "页面结构异常或未识别");
                batch_failed = true;
                if is_natural && current_page == 1 {
                    end_reached = true;
                    break;
                }
                continue;
            };
            any_page_succeeded = true;
            if bound_user_info.is_none() && parsed.bound_user.is_some() {
                bound_user_info = parsed.bound_user;
            }
            if !is_shorts_list {
                if discovered_shorts_url.is_none() && parsed.shorts_listing_url.is_some() {
                    discovered_shorts_url = parsed.shorts_listing_url;
                }
                if discovered_inline_shorts.is_empty() && !parsed.inline_shorts.is_empty() {
                    discovered_inline_shorts = parsed.inline_shorts;
                }
            }
            if let Some(max_pages) = parsed.max_pages
                && known_max_pages.is_none_or(|current| max_pages < current)
            {
                known_max_pages = Some(max_pages);
            }
            if let Some(callback) = &options.on_profile
                && !profile_found
                && (!parsed.avatar_url.is_empty() || !parsed.display_name.is_empty())
            {
                profile_found = true;
                callback(parsed.avatar_url, parsed.display_name).await;
            }
            if let Some(callback) = &options.on_subscribe_action
                && !subscribe_notified
                && let Some(action) = parsed.subscribe_action
            {
                subscribe_notified = true;
                callback(action, referer).await;
            }
            if parsed.skipped_locked > 0 {
                ctx.emit(
                    "INFO",
                    &format!(
                        "[xHamster 扫描] 第 {current_page} 页跳过 {} 个仅上传者可见/锁定视频。",
                        parsed.skipped_locked
                    ),
                );
            }
            if raw_items.is_empty() {
                if parsed.skipped_locked > 0 {
                    if !specific_map.is_empty()
                        && let Some(selected) = selection.as_ref()
                        && specific_map.get(&current_page).is_some_and(|indices| {
                            indices.iter().any(|index| *index >= selected.total)
                        })
                    {
                        report_error(
                            current_page,
                            &format!("部分指定位置超出此页 {} 个视频", selected.total),
                        );
                    }
                    consecutive_locked_only_pages += 1;
                    let reached_known_end = known_max_pages.is_some_and(|max| current_page >= max);
                    if is_natural
                        && (reached_known_end
                            || (known_max_pages.is_none() && consecutive_locked_only_pages >= 3))
                    {
                        trusted_end = reached_known_end;
                        end_reached = true;
                        break;
                    }
                    continue;
                }
                if is_natural && current_page == 1 {
                    if is_shorts_list {
                        ctx.emit("INFO", "[xHamster 扫描] 短视频列表首页为空。");
                    } else if effective_target_type.as_deref() == Some("favorites") {
                        ctx.emit(
                            "WARNING",
                            "[xHamster 扫描] Favorites 首页为空，可能无收藏或 Cookie 无权访问。",
                        );
                    } else {
                        ctx.emit("WARNING", "[xHamster 扫描] 列表首页未找到视频项。");
                    }
                }
                if is_natural {
                    trusted_end = true;
                    end_reached = true;
                    break;
                }
                if !specific_map.is_empty() {
                    report_error(current_page, "未找到指定的视频位置");
                }
                continue;
            }
            consecutive_locked_only_pages = 0;
            let mut added_this_page = 0usize;
            let mut new_unique_on_page = 0usize;
            let total_on_page = selection
                .as_ref()
                .map(|selected| selected.total)
                .unwrap_or(raw_items.len() as i64);
            if let Some(indices) = specific_map.get(&current_page)
                && indices.iter().any(|index| *index >= total_on_page)
            {
                report_error(
                    current_page,
                    &format!("部分指定位置超出此页 {total_on_page} 个视频"),
                );
            }
            let mut page_videos: Vec<ListedVideo> = Vec::new();
            let known_on_page = if let Some(callback) = &options.lookup_skipped {
                let vkeys: Vec<String> = raw_items.iter().map(|item| item.0.clone()).collect();
                callback(vkeys).await
            } else {
                BTreeSet::new()
            };
            for (index, (vkey, url, title, published_at, duration_seconds)) in
                raw_items.iter().enumerate()
            {
                let mut item_idx = index as i64 + 1;
                if let Some(selected) = selection.as_ref()
                    && let Some(slot) = selected.slots.get(index)
                {
                    item_idx = *slot;
                }
                if seen_all_vkeys.contains(vkey) {
                    continue;
                }
                seen_all_vkeys.insert(vkey.clone());
                new_unique_on_page += 1;
                if skip_set.contains(vkey)
                    || external_seen.contains(vkey)
                    || known_on_page.contains(vkey)
                {
                    continue;
                }
                page_videos.push(ListedVideo {
                    viewkey: vkey.clone(),
                    url: url.clone(),
                    title: title.clone(),
                    page_num: current_page,
                    item_num: item_idx,
                    total_on_page,
                    published_at: published_at.clone(),
                    duration_seconds: *duration_seconds,
                });
                added_this_page += 1;
            }
            if let Some(callback) = &options.on_page
                && !page_videos.is_empty()
                && let Err(err) = callback(page_videos.clone()).await
            {
                report_error(current_page, &format!("保存分页结果失败: {err}"));
                return collected;
            }
            collected.extend(page_videos);
            if new_unique_on_page > 0 && current_page > highest_valid_page {
                highest_valid_page = current_page;
            }
            ctx.emit(
                "INFO",
                &format!(
                    "[xHamster 扫描] 第 {current_page} 页解析到 {total_on_page} 个视频，筛选后待处理 {added_this_page} 个。"
                ),
            );
            {
                let mut reported = reported_pages.lock().unwrap_or_else(|e| e.into_inner());
                if current_page > *reported {
                    *reported = current_page;
                }
            }
            if let Some(callback) = &options.on_page_progress {
                callback(current_page, total_on_page, collected.len() as i64);
            }
            if is_natural && current_page > 1 {
                if new_unique_on_page == 0 {
                    consecutive_duplicate_pages += 1;
                } else {
                    consecutive_duplicate_pages = 0;
                }
            }
            let duplicate_page = is_natural && current_page > 1 && new_unique_on_page == 0;
            if duplicate_page && consecutive_duplicate_pages >= XH_DUPLICATE_PAGE_LIMIT {
                report_error(
                    current_page,
                    &format!(
                        "连续 {consecutive_duplicate_pages} 页没有新增视频（疑似上游重复返回同一页），扫描未完成"
                    ),
                );
                end_reached = true;
                break;
            }
            if is_natural && known_max_pages.is_some_and(|max| current_page >= max) {
                trusted_end = true;
                end_reached = true;
                break;
            }
            if duplicate_page {
                match known_max_pages {
                    Some(max) if current_page < max => {
                        // Upstream still claims more pages: consume them and
                        // keep de-duplicating by viewkey instead of stopping.
                        ctx.emit(
                            "INFO",
                            &format!(
                                "[xHamster 扫描] 第 {current_page} 页无新增唯一视频，但上游声明共 {max} 页，继续扫描后续页面。"
                            ),
                        );
                    }
                    _ => {
                        report_error(
                            current_page,
                            "列表页重复返回已扫描内容且没有可信的总页数，无法确认已到末页，扫描未完成",
                        );
                        end_reached = true;
                        break;
                    }
                }
            }
            if options.catch_up
                && !batch_failed
                && let Some(last) = raw_items.last()
                && (skip_set.contains(&last.0) || known_on_page.contains(&last.0))
            {
                ctx.emit(
                    "INFO",
                    &format!("[xHamster 扫描] 第 {current_page} 页已衔接已知视频，结束补扫。"),
                );
                end_reached = true;
                break;
            }
        }
        if batch_failed {
            any_batch_failed = true;
        }
        if is_natural && batch_failed {
            break;
        }
    }

    let make_sub_progress =
        |reported: &Arc<Mutex<i64>>, found: i64| -> Option<OnPageProgressCallback> {
            let parent = options.on_page_progress.clone()?;
            let page_offset = *reported.lock().unwrap_or_else(|e| e.into_inner());
            let reported_for_sub = reported.clone();
            Some(Arc::new(move |sub_page, sub_page_total, sub_found| {
                let total_page = page_offset + sub_page;
                {
                    let mut current = reported_for_sub.lock().unwrap_or_else(|e| e.into_inner());
                    if total_page > *current {
                        *current = total_page;
                    }
                }
                parent(total_page, sub_page_total, found + sub_found);
            }))
        };

    if include_bound_user
        && is_natural
        && any_page_succeeded
        && effective_target_type.as_deref() == Some("creator")
        && bound_user_info.is_some()
        && !ctx.is_cancelled()
    {
        if let Some((bound_slug, bound_url)) = bound_user_info.clone() {
            ctx.emit(
                "INFO",
                &format!(
                    "[xHamster 扫描] 检测到创作者绑定上传号 {bound_slug}，补扫其用户视频页以合并遗漏视频: {bound_url}"
                ),
            );
            let mut sub_options = options.clone();
            sub_options.target_type = Some("users".to_owned());
            sub_options.pages_spec = None;
            sub_options.videos_spec = None;
            sub_options.profile_username = Some(bound_slug.clone());
            sub_options.on_profile = None;
            sub_options.on_canonical_target = None;
            sub_options.on_subscribe_action = None;
            sub_options.on_page_progress =
                make_sub_progress(&reported_pages, collected.len() as i64);
            sub_options.on_pages_discovered = None;
            sub_options.known_pages_hint = None;
            sub_options.include_bound_user = false;
            sub_options.include_shorts = include_shorts;
            sub_options.already_seen_vkeys = Some(union_seen(&seen_all_vkeys, &external_seen));
            sub_options.xh_first_pages = None;
            let extra_videos =
                Box::pin(scan_xhamster_list_pages(ctx, &bound_url, &sub_options)).await;
            seen_all_vkeys.extend(extra_videos.iter().map(|video| video.viewkey.clone()));
            collected.extend(extra_videos.iter().cloned());
            ctx.emit(
                "INFO",
                &format!(
                    "[xHamster 扫描] 绑定上传号 {bound_slug} 补扫完成，补充 {} 个不重复视频。",
                    extra_videos.len()
                ),
            );
        }
    } else if include_bound_user
        && is_natural
        && any_page_succeeded
        && matches!(effective_target_type.as_deref(), Some("user" | "users"))
        && !ctx.is_cancelled()
    {
        let parsed_active = parse_xhamster_target_from_url(&active_list_url);
        let user_slug = if let Some(profile) = effective_profile_username
            .as_ref()
            .filter(|profile| !profile.is_empty() && profile.as_str() != "_currentUser_")
        {
            profile.clone()
        } else if let Some((target_type, slug)) = parsed_active {
            if target_type == "users" {
                slug
            } else {
                String::new()
            }
        } else {
            String::new()
        };
        let linked_creator = if user_slug.is_empty() {
            None
        } else {
            resolve_xhamster_linked_creator(ctx, &user_slug, options.timeout).await
        };
        if let Some((creator_type, creator_slug, creator_url)) = linked_creator {
            ctx.emit(
                "INFO",
                &format!(
                    "[xHamster 扫描] 检测到用户 {user_slug} 绑定创作者主页 {creator_slug} ({creator_type})，补扫创作者视频页以合并合拍及关联视频: {creator_url}"
                ),
            );
            let mut sub_options = options.clone();
            sub_options.target_type = Some(creator_type.clone());
            sub_options.pages_spec = None;
            sub_options.videos_spec = None;
            sub_options.profile_username = Some(creator_slug.clone());
            sub_options.on_profile = None;
            sub_options.on_canonical_target = None;
            sub_options.on_subscribe_action = None;
            sub_options.on_page_progress =
                make_sub_progress(&reported_pages, collected.len() as i64);
            sub_options.on_pages_discovered = None;
            sub_options.known_pages_hint = None;
            sub_options.include_bound_user = false;
            sub_options.include_shorts = include_shorts
                && discovered_shorts_url.is_none()
                && discovered_inline_shorts.is_empty();
            sub_options.already_seen_vkeys = Some(union_seen(&seen_all_vkeys, &external_seen));
            sub_options.xh_first_pages = None;
            let extra_videos =
                Box::pin(scan_xhamster_list_pages(ctx, &creator_url, &sub_options)).await;
            seen_all_vkeys.extend(extra_videos.iter().map(|video| video.viewkey.clone()));
            collected.extend(extra_videos.iter().cloned());
            ctx.emit(
                "INFO",
                &format!(
                    "[xHamster 扫描] 关联创作者主页 {creator_slug} 补扫完成，补充 {} 个不重复视频。",
                    extra_videos.len()
                ),
            );
        }
    }

    if include_shorts
        && is_natural
        && any_page_succeeded
        && !is_shorts_list
        && effective_target_type.as_deref() != Some("favorites")
        && !ctx.is_cancelled()
    {
        if let Some(shorts_url) = discovered_shorts_url.clone() {
            ctx.emit(
                "INFO",
                &format!("[xHamster 扫描] 检测到目标包含短视频列表，补充扫描 Shorts: {shorts_url}"),
            );
            let mut sub_options = options.clone();
            sub_options.target_type = effective_target_type.clone();
            sub_options.pages_spec = None;
            sub_options.videos_spec = None;
            sub_options.profile_username = effective_profile_username.clone();
            sub_options.on_profile = None;
            sub_options.on_canonical_target = None;
            sub_options.on_subscribe_action = None;
            sub_options.on_page_progress =
                make_sub_progress(&reported_pages, collected.len() as i64);
            sub_options.on_pages_discovered = None;
            sub_options.known_pages_hint = None;
            sub_options.include_bound_user = false;
            sub_options.include_shorts = false;
            sub_options.already_seen_vkeys = Some(union_seen(&seen_all_vkeys, &external_seen));
            sub_options.xh_first_pages = None;
            let extra_shorts =
                Box::pin(scan_xhamster_list_pages(ctx, &shorts_url, &sub_options)).await;
            seen_all_vkeys.extend(extra_shorts.iter().map(|video| video.viewkey.clone()));
            collected.extend(extra_shorts.iter().cloned());
            ctx.emit(
                "INFO",
                &format!(
                    "[xHamster 扫描] Shorts 补扫完成，补充 {} 个待处理短视频。",
                    extra_shorts.len()
                ),
            );
        } else if !discovered_inline_shorts.is_empty() {
            let known_inline = if let Some(callback) = &options.lookup_skipped {
                let vkeys: Vec<String> = discovered_inline_shorts
                    .iter()
                    .map(|item| item.0.clone())
                    .collect();
                callback(vkeys).await
            } else {
                BTreeSet::new()
            };
            let mut inline_videos: Vec<ListedVideo> = Vec::new();
            let total_inline = discovered_inline_shorts.len() as i64;
            for (index, (vkey, url, title, published_at, duration_seconds)) in
                discovered_inline_shorts.iter().enumerate()
            {
                if seen_all_vkeys.contains(vkey) || external_seen.contains(vkey) {
                    continue;
                }
                seen_all_vkeys.insert(vkey.clone());
                if skip_set.contains(vkey) || known_inline.contains(vkey) {
                    continue;
                }
                inline_videos.push(ListedVideo {
                    viewkey: vkey.clone(),
                    url: url.clone(),
                    title: title.clone(),
                    page_num: 1,
                    item_num: index as i64 + 1,
                    total_on_page: total_inline,
                    published_at: published_at.clone(),
                    duration_seconds: *duration_seconds,
                });
            }
            if !inline_videos.is_empty() {
                if let Some(callback) = &options.on_page
                    && let Err(err) = callback(inline_videos.clone()).await
                {
                    report_error(1, &format!("保存分页结果失败: {err}"));
                    return collected;
                }
                collected.extend(inline_videos.clone());
                if let Some(callback) = &options.on_page_progress {
                    let reported = *reported_pages.lock().unwrap_or_else(|e| e.into_inner());
                    callback(reported.max(1), total_inline, collected.len() as i64);
                }
                ctx.emit(
                    "INFO",
                    &format!(
                        "[xHamster 扫描] 从页面 Shorts 区块补充 {} 个待处理短视频。",
                        inline_videos.len()
                    ),
                );
            }
        }
    }
    // Only a clean, natural, complete scan may refresh `known_pages`, and it
    // reports the highest page that actually contributed a new video (so
    // repeated pages are never counted). Bound-user / shorts sub-scans share
    // the wrapped error callback above, so their failures also suppress this.
    if is_natural
        && !is_shorts_list
        && !options.catch_up
        && !any_batch_failed
        && !scan_had_error.load(Ordering::SeqCst)
        && any_page_succeeded
        && !ctx.is_cancelled()
        && trusted_end
        && highest_valid_page > 0
        && let Some(callback) = &options.on_pages_discovered
    {
        callback(highest_valid_page).await;
    }
    collected
}
