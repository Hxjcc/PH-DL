//! List-page pagination parser and video link scanner.
//!
//! Semantic port of the PornHub branch of
//! `backend/app/parsers/list_scanner.py`.

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use rand::Rng;
use regex::Regex;
use scraper::ElementRef;
use std::sync::LazyLock;

use crate::config::SelectorSettings;
use crate::parsers::client::{FetchOptions, PowFetchResult, TaskHttpContext, TaskHttpError};
use crate::parsers::html::{
    collapse_whitespace, element_text, node_identity, parse_document, parse_selector, select_many,
    select_one,
};
use crate::parsers::pornhub::target::{SubscribeAction, extract_subscribe_action};
use crate::parsers::pornhub::video::{parse_duration_seconds, safe_video_page_url};
use crate::parsers::util::{parse_query_map, unquote, url_path, urljoin};
use crate::parsers::xhamster::list_scanner::scan_xhamster_list_pages;
use crate::parsers::xhamster::profile::XhFirstPages;
use crate::parsers::xhamster::url::{
    build_xhamster_list_url, build_xhamster_shorts_list_url, is_xhamster_url,
};
use crate::services::filename::extract_date_from_cdn_url;

pub use crate::parsers::list_scanner::{parse_page_specs, parse_page_video_specs};

pub const PH_BASE_URL: &str = "https://www.pornhub.com";

static VIEWKEY_IN_HREF_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"viewkey=([a-zA-Z0-9]+)").expect("viewkey href regex"));
static NON_ALNUM_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"[^a-z0-9]+").expect("avatar name regex"));

pub type BoxFuture<T> = Pin<Box<dyn Future<Output = T> + Send>>;
pub type OnProfileCallback = Arc<dyn Fn(String, String) -> BoxFuture<()> + Send + Sync>;
pub type OnCanonicalTargetCallback = Arc<dyn Fn(String, String) -> BoxFuture<()> + Send + Sync>;
pub type OnSubscribeActionCallback =
    Arc<dyn Fn(SubscribeAction, String) -> BoxFuture<()> + Send + Sync>;
pub type OnPageCallback =
    Arc<dyn Fn(Vec<ListedVideo>) -> BoxFuture<anyhow::Result<()>> + Send + Sync>;
pub type OnPageProgressCallback = Arc<dyn Fn(i64, i64, i64) + Send + Sync>;
pub type OnPagesDiscoveredCallback = Arc<dyn Fn(i64) -> BoxFuture<()> + Send + Sync>;
pub type OnErrorCallback = Arc<dyn Fn(String) + Send + Sync>;
pub type LookupSkippedCallback =
    Arc<dyn Fn(Vec<String>) -> BoxFuture<BTreeSet<String>> + Send + Sync>;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListedVideo {
    pub viewkey: String,
    pub url: String,
    pub title: String,
    pub page_num: i64,
    pub item_num: i64,
    pub total_on_page: i64,
    pub published_at: String,
    pub duration_seconds: i64,
}

pub type VideoCard = (String, String, String, String, i64);

#[derive(Clone)]
pub struct ScanListOptions {
    pub target_type: Option<String>,
    pub pages_spec: Option<String>,
    pub videos_spec: Option<String>,
    pub catch_up: bool,
    pub skip_vkeys: Option<BTreeSet<String>>,
    pub lookup_skipped: Option<LookupSkippedCallback>,
    pub delay_min: f64,
    pub delay_max: f64,
    pub page_concurrency: usize,
    pub timeout: f64,
    pub profile_username: Option<String>,
    pub on_profile: Option<OnProfileCallback>,
    pub on_canonical_target: Option<OnCanonicalTargetCallback>,
    pub on_subscribe_action: Option<OnSubscribeActionCallback>,
    pub on_page: Option<OnPageCallback>,
    pub on_page_progress: Option<OnPageProgressCallback>,
    pub on_pages_discovered: Option<OnPagesDiscoveredCallback>,
    pub known_pages_hint: Option<i64>,
    pub on_error: Option<OnErrorCallback>,
    pub include_bound_user: bool,
    pub include_shorts: bool,
    pub already_seen_vkeys: Option<BTreeSet<String>>,
    pub xh_first_pages: Option<Arc<XhFirstPages>>,
}

impl Default for ScanListOptions {
    fn default() -> Self {
        Self {
            target_type: None,
            pages_spec: None,
            videos_spec: None,
            catch_up: false,
            skip_vkeys: None,
            lookup_skipped: None,
            delay_min: 0.5,
            delay_max: 1.5,
            page_concurrency: 1,
            timeout: 20.0,
            profile_username: None,
            on_profile: None,
            on_canonical_target: None,
            on_subscribe_action: None,
            on_page: None,
            on_page_progress: None,
            on_pages_discovered: None,
            known_pages_hint: None,
            on_error: None,
            include_bound_user: true,
            include_shorts: true,
            already_seen_vkeys: None,
            xh_first_pages: None,
        }
    }
}

const EXCLUDED_ANCESTOR_TAGS: &[&str] = &["header", "nav", "footer", "aside"];
const EXCLUDED_ANCESTOR_IDS: &[&str] = &[
    "header",
    "headermenucontainer",
    "headermainmenu",
    "headermainmenuinner",
    "dropdownheadersubmenu",
    "hottestmenusection",
    "recommmenusection",
    "recommendedvideos",
    "relatedvideos",
    "footer",
    "sidebar",
];
const EXCLUDED_ANCESTOR_CLASSES: &[&str] = &[
    "headerwrapper",
    "headersubmenu",
    "innerheadersubmenu",
    "widedropdown",
    "dropdownhottestvideos",
    "dropdownreccomendedvideos",
    "dropdownrecommendedvideos",
    "underplayerthumbs",
    "relatedvideos",
    "recommendedvideos",
];
const EMPTY_LIST_STATE_SELECTORS: &[&str] = &[
    "div.emptyBoxWrapper",
    ".emptyBoxWrapper",
    ".noVideos",
    ".emptyState",
];
const BUILTIN_MAIN_CONTAINERS: &[&str] = &["ul#mostRecentVideosSection", "ul#showAllChanelVideos"];

fn is_non_content_video_node(node: ElementRef<'_>) -> bool {
    let mut current = Some(node);
    let mut depth = 0;
    while let Some(element) = current {
        if depth >= 32 {
            break;
        }
        depth += 1;
        let tag = element.value().name().to_lowercase();
        if EXCLUDED_ANCESTOR_TAGS.contains(&tag.as_str()) {
            return true;
        }
        if matches!(tag.as_str(), "body" | "html" | "-root") {
            break;
        }
        let node_id = element.attr("id").unwrap_or("").trim().to_lowercase();
        if !node_id.is_empty() && EXCLUDED_ANCESTOR_IDS.contains(&node_id.as_str()) {
            return true;
        }
        let cls = element.attr("class").unwrap_or("").trim().to_lowercase();
        if !cls.is_empty() {
            for token in cls.split_whitespace() {
                if EXCLUDED_ANCESTOR_CLASSES.contains(&token) {
                    return true;
                }
            }
        }
        current = element.parent().and_then(ElementRef::wrap);
    }
    false
}

fn decoded_path_segments(url: &str) -> Vec<String> {
    let path = url_path(url);
    path.trim_matches('/')
        .split('/')
        .filter(|part| !part.is_empty())
        .map(|part| unquote(part).to_lowercase())
        .collect()
}

fn is_off_target_redirect(initial_url: &str, final_url: &str, target_type: Option<&str>) -> bool {
    if initial_url.is_empty() || final_url.is_empty() {
        return false;
    }
    let req_path = url_path(initial_url).trim_matches('/').to_lowercase();
    let fin_path = url_path(final_url).trim_matches('/').to_lowercase();
    if req_path.is_empty() || fin_path == req_path {
        return false;
    }
    let req_parts = decoded_path_segments(initial_url);
    let fin_parts = decoded_path_segments(final_url);
    let mut norm_type = target_type.unwrap_or("").trim().to_lowercase();
    if norm_type.is_empty()
        && let Some(first) = req_parts.first()
    {
        match first.as_str() {
            "model" | "pornstar" => norm_type = first.clone(),
            "channel" | "channels" => norm_type = "channel".to_owned(),
            "likedvideos" => norm_type = "liked".to_owned(),
            "users" | "user" if req_parts.iter().any(|p| p == "favorites") => {
                norm_type = "favorites".to_owned()
            }
            _ => {}
        }
    }
    match norm_type.as_str() {
        "model" | "pornstar" => {
            if fin_parts.len() < 3 {
                return true;
            }
            if !matches!(
                fin_parts[0].as_str(),
                "model" | "pornstar" | "channels" | "channel"
            ) {
                return true;
            }
            !fin_parts[2..].iter().any(|part| part == "videos")
        }
        "channel" => {
            if fin_parts.len() < 3 {
                return true;
            }
            if !matches!(fin_parts[0].as_str(), "channels" | "channel") {
                return true;
            }
            !fin_parts[2..].iter().any(|part| part == "videos")
        }
        "favorites" => {
            if fin_parts.len() < 3 {
                return true;
            }
            if !matches!(fin_parts[0].as_str(), "users" | "user")
                || !fin_parts.iter().any(|part| part == "favorites")
            {
                return true;
            }
            false
        }
        "liked" => fin_parts.is_empty() || !fin_parts[0].contains("liked"),
        _ => false,
    }
}

pub fn extract_canonical_target_from_url(
    final_url: &str,
    target_type: Option<&str>,
) -> Option<(String, String)> {
    if final_url.is_empty() {
        return None;
    }
    let parts: Vec<String> = url_path(final_url)
        .trim_matches('/')
        .split('/')
        .filter(|part| !part.is_empty())
        .map(|part| unquote(part).trim().to_owned())
        .collect();
    if parts.len() < 3 {
        return None;
    }
    let head = parts[0].to_lowercase();
    let slug = parts[1].trim().to_owned();
    if slug.is_empty() {
        return None;
    }
    let rest_lower: Vec<String> = parts[2..].iter().map(|p| p.to_lowercase()).collect();
    let norm_type = target_type.unwrap_or("").trim().to_lowercase();
    if matches!(head.as_str(), "model" | "pornstar")
        && rest_lower.iter().any(|part| part == "videos")
        && matches!(norm_type.as_str(), "" | "model" | "pornstar")
    {
        return Some((head, slug));
    }
    if matches!(head.as_str(), "users" | "user")
        && rest_lower.iter().any(|part| part == "favorites")
        && matches!(norm_type.as_str(), "" | "favorites")
    {
        return Some(("favorites".to_owned(), slug));
    }
    None
}

pub fn build_target_list_url(
    username: Option<&str>,
    target_type: &str,
    site: &str,
    shorts_only: bool,
) -> String {
    let site_low = if site.trim().is_empty() {
        "pornhub"
    } else {
        site.trim()
    }
    .to_lowercase();
    if matches!(site_low.as_str(), "xhamster" | "xh") {
        if shorts_only {
            let shorts_url = build_xhamster_shorts_list_url(username, target_type, 1);
            if !shorts_url.is_empty() {
                return shorts_url;
            }
        }
        return build_xhamster_list_url(username, target_type, 1);
    }
    let target_type = if target_type.trim().is_empty() {
        "model"
    } else {
        target_type.trim()
    }
    .to_lowercase();
    if target_type == "liked" {
        return format!("{PH_BASE_URL}/likedvideos");
    }
    let raw_name = username.unwrap_or("").trim();
    if target_type == "favorites" {
        let quoted_lower = crate::parsers::util::quote(&raw_name.to_lowercase(), "");
        return format!("{PH_BASE_URL}/users/{quoted_lower}/videos/favorites");
    }
    let quoted = crate::parsers::util::quote(raw_name, "");
    if target_type == "pornstar" {
        return format!("{PH_BASE_URL}/pornstar/{quoted}/videos/upload");
    }
    format!("{PH_BASE_URL}/{target_type}/{quoted}/videos")
}

fn extract_card_published_and_duration(li: ElementRef<'_>) -> (String, i64) {
    let mut published_at = String::new();
    let mut duration_seconds: i64 = 0;
    let image_selector = parse_selector("img");
    if let Some(selector) = image_selector {
        let imgs: Vec<ElementRef<'_>> = li.select(&selector).collect();
        for attr_name in [
            "data-mediabook",
            "data-path",
            "data-mediumthumb",
            "data-thumb_url",
            "data-src",
            "src",
        ] {
            for img in &imgs {
                let candidate = extract_date_from_cdn_url(img.value().attr(attr_name));
                if !candidate.is_empty() {
                    published_at = candidate;
                    break;
                }
            }
            if !published_at.is_empty() {
                break;
            }
        }
    }
    if published_at.is_empty() {
        let raw_html = li.html();
        published_at = extract_date_from_cdn_url(Some(&raw_html));
    }
    let duration_selectors = vec!["var.duration".to_owned(), ".duration".to_owned()];
    if let Some(duration_node) = select_one(li, &duration_selectors) {
        let text = element_text(duration_node);
        duration_seconds = parse_duration_seconds(&text);
    }
    (published_at, duration_seconds)
}

fn collect_nodes<'a>(
    root: ElementRef<'a>,
    selectors: &[String],
    skip_chrome: bool,
) -> Vec<ElementRef<'a>> {
    let mut nodes = Vec::new();
    let mut seen: HashSet<usize> = HashSet::new();
    for selector_text in selectors {
        let trimmed = selector_text.trim();
        if trimmed.is_empty() {
            continue;
        }
        let Some(selector) = parse_selector(trimmed) else {
            continue;
        };
        for node in root.select(&selector) {
            if skip_chrome && is_non_content_video_node(node) {
                continue;
            }
            let id = node_identity(node);
            if seen.insert(id) {
                nodes.push(node);
            }
        }
    }
    nodes
}

fn extract_video_cards(
    tree: ElementRef<'_>,
    selectors: &SelectorSettings,
    target_type: Option<&str>,
) -> Vec<VideoCard> {
    let norm_type = target_type
        .map(|value| value.trim().to_lowercase())
        .filter(|value| !value.is_empty());

    let mut search_roots: Vec<ElementRef<'_>> = vec![tree];
    if norm_type.is_none() || matches!(norm_type.as_deref(), Some("model" | "pornstar")) {
        let mut vids_sels: Vec<String> = Vec::new();
        if !selectors
            .pornstar_page_video_container_check
            .trim()
            .is_empty()
        {
            vids_sels.push(selectors.pornstar_page_video_container_check.clone());
        }
        if !vids_sels.iter().any(|sel| sel == "div.profileVids") {
            vids_sels.push("div.profileVids".to_owned());
        }
        let mut primary_roots = collect_nodes(tree, &vids_sels, true);
        if primary_roots.is_empty() && matches!(norm_type.as_deref(), Some("model" | "pornstar")) {
            primary_roots = collect_nodes(tree, &["div#profileContent".to_owned()], true);
        }
        if !primary_roots.is_empty() {
            search_roots = primary_roots;
        }
    }

    let mut main_container_sels = selectors.split_list("list_page_main_containers");
    for extra in BUILTIN_MAIN_CONTAINERS {
        if !main_container_sels.iter().any(|sel| sel == extra) {
            main_container_sels.push((*extra).to_owned());
        }
    }
    let mut li_in_container = selectors.split_list("list_page_li_in_container");
    if !li_in_container
        .iter()
        .any(|sel| sel == "li[data-video-vkey]")
    {
        li_in_container.push("li[data-video-vkey]".to_owned());
    }

    let mut li_items: Vec<ElementRef<'_>> = Vec::new();
    let mut main_containers: Vec<ElementRef<'_>> = Vec::new();
    for root in &search_roots {
        main_containers.extend(collect_nodes(*root, &main_container_sels, true));
    }
    for container in &main_containers {
        let candidates: Vec<ElementRef<'_>> = select_many(*container, &li_in_container)
            .into_iter()
            .filter(|node| !is_non_content_video_node(*node))
            .collect();
        if candidates.len() > li_items.len() {
            li_items = candidates;
        }
    }

    let empty_selectors: Vec<String> = EMPTY_LIST_STATE_SELECTORS
        .iter()
        .map(|selector| (*selector).to_owned())
        .collect();
    let has_explicit_empty = !main_containers.is_empty()
        || search_roots
            .iter()
            .any(|root| select_one(*root, &empty_selectors).is_some());

    if li_items.is_empty() && !has_explicit_empty {
        let fallback_sels = selectors.split_list("list_page_li_fallback");
        for root in &search_roots {
            li_items.extend(collect_nodes(*root, &fallback_sels, true));
        }
    }
    if li_items.is_empty()
        && !has_explicit_empty
        && let Some(selector) = parse_selector("li[data-video-vkey]")
    {
        for root in &search_roots {
            li_items.extend(
                root.select(&selector)
                    .filter(|node| !is_non_content_video_node(*node)),
            );
        }
    }

    let mut link_sels = selectors.split_list("list_page_video_link_tag_primary");
    if !selectors
        .list_page_video_link_tag_fallback_href
        .trim()
        .is_empty()
    {
        link_sels.push(selectors.list_page_video_link_tag_fallback_href.clone());
    }
    let combined_link_sel = link_sels.join(", ");
    let combined_link_selector = if combined_link_sel.is_empty() {
        None
    } else {
        parse_selector(&combined_link_sel)
    };
    let span_title_sels = selectors.split_list("list_page_video_span_div_for_title");

    let mut results: Vec<VideoCard> = Vec::new();
    let mut seen_vkeys: BTreeSet<String> = BTreeSet::new();
    for li in li_items {
        let mut vkey: Option<String> = li
            .attr("_vkey")
            .filter(|value| !value.is_empty())
            .or_else(|| li.attr("data-video-vkey").filter(|value| !value.is_empty()))
            .or_else(|| li.attr("data-vkey").filter(|value| !value.is_empty()))
            .map(str::to_owned);
        let a_tag = combined_link_selector
            .as_ref()
            .and_then(|selector| li.select(selector).next());
        let href = a_tag
            .and_then(|tag| tag.attr("href"))
            .unwrap_or("")
            .trim()
            .to_owned();
        let has_vkey = vkey.as_deref().is_some_and(|value| !value.is_empty());
        if !(a_tag.is_some() && (has_vkey || href.contains("viewkey="))) {
            continue;
        }
        if !href.is_empty()
            && let Some(captures) = VIEWKEY_IN_HREF_RE.captures(&href)
        {
            vkey = Some(captures[1].to_owned());
        }
        let Some(vkey) = vkey.filter(|value| !value.is_empty()) else {
            continue;
        };
        if href.is_empty() || seen_vkeys.contains(&vkey) {
            continue;
        }
        let Some(a_tag) = a_tag else {
            continue;
        };
        let mut title = a_tag.attr("title").unwrap_or("").trim().to_owned();
        if title.is_empty()
            && !selectors.list_page_video_image_for_title.trim().is_empty()
            && let Some(image_selector) = parse_selector(&selectors.list_page_video_image_for_title)
            && let Some(img) = a_tag.select(&image_selector).next()
        {
            title = img.attr("alt").unwrap_or("").trim().to_owned();
        }
        if title.is_empty()
            && let Some(title_node) = select_one(li, &span_title_sels)
        {
            title = element_text(title_node).trim().to_owned();
        }
        if title.is_empty() {
            title = "未知标题".to_owned();
        }
        let (published_at, duration_seconds) = extract_card_published_and_duration(li);
        seen_vkeys.insert(vkey.clone());
        let page_url = urljoin(PH_BASE_URL, &href);
        results.push((
            vkey.clone(),
            safe_video_page_url(Some(&page_url), "pornhub", &vkey),
            title,
            published_at,
            duration_seconds,
        ));
    }
    results
}

pub fn extract_video_cards_from_list_page(
    html: &str,
    selectors: &SelectorSettings,
    target_type: Option<&str>,
) -> Vec<VideoCard> {
    if html.is_empty() {
        return Vec::new();
    }
    let document = parse_document(html);
    extract_video_cards(document.root_element(), selectors, target_type)
}

pub fn extract_video_links_from_list_page(
    html: &str,
    selectors: &SelectorSettings,
    target_type: Option<&str>,
) -> Vec<(String, String, String)> {
    extract_video_cards_from_list_page(html, selectors, target_type)
        .into_iter()
        .map(|(vkey, url, title, _, _)| (vkey, url, title))
        .collect()
}

const GENERIC_AVATAR_ALTS: &[&str] =
    &["avatar", "user avatar", "profile picture", "default avatar"];

fn normalize_avatar_name(value: &str) -> String {
    NON_ALNUM_RE
        .replace_all(&value.to_lowercase(), "")
        .into_owned()
}

pub fn extract_target_display_name(html: &str, username: Option<&str>) -> String {
    if html.is_empty() {
        return String::new();
    }
    let document = parse_document(html);
    let tree = document.root_element();
    let wanted_name = normalize_avatar_name(username.unwrap_or(""));
    let primary_selector = parse_selector("img#getAvatar, img.jcrop-preview");
    if let Some(selector) = primary_selector {
        for img in tree.select(&selector) {
            let alt = img.attr("alt").unwrap_or("").trim();
            if !alt.is_empty() && !GENERIC_AVATAR_ALTS.contains(&alt.to_lowercase().as_str()) {
                return alt.to_owned();
            }
        }
    }
    if let Some(selector) = parse_selector(".profileUserName") {
        for node in tree.select(&selector) {
            let text = collapse_whitespace(&element_text(node));
            if !text.is_empty() && !GENERIC_AVATAR_ALTS.contains(&text.to_lowercase().as_str()) {
                return text;
            }
        }
    }
    if let Some(selector) = parse_selector("img.avatarTrigger, img.avatar, img.small-avatar") {
        for img in tree.select(&selector) {
            let alt = img.attr("alt").unwrap_or("").trim();
            let lower = alt.to_lowercase();
            if alt.is_empty() || GENERIC_AVATAR_ALTS.contains(&lower.as_str()) {
                continue;
            }
            let alt_name = normalize_avatar_name(alt);
            if !wanted_name.is_empty()
                && !alt_name.is_empty()
                && !alt_name.contains(&wanted_name)
                && !wanted_name.contains(&alt_name)
            {
                continue;
            }
            return alt.to_owned();
        }
    }
    String::new()
}

pub fn extract_target_avatar(html: &str, username: Option<&str>) -> String {
    if html.is_empty() {
        return String::new();
    }
    let document = parse_document(html);
    let tree = document.root_element();
    let wanted_name = normalize_avatar_name(username.unwrap_or(""));

    let src_of = |img: ElementRef<'_>| -> String {
        let src = img
            .attr("src")
            .filter(|value| !value.trim().is_empty())
            .or_else(|| img.attr("data-src"))
            .unwrap_or("")
            .trim();
        if src.is_empty() || src.starts_with("data:") {
            return String::new();
        }
        let url = urljoin(PH_BASE_URL, src);
        if url.contains("/pics/users/default/") {
            return String::new();
        }
        url
    };

    if let Some(selector) = parse_selector("img#getAvatar, img.jcrop-preview") {
        for img in tree.select(&selector) {
            let src = src_of(img);
            if !src.is_empty() {
                return src;
            }
        }
    }
    if let Some(selector) = parse_selector("img.avatarTrigger, img.avatar, img.small-avatar") {
        for img in tree.select(&selector) {
            let alt_name = normalize_avatar_name(img.attr("alt").unwrap_or(""));
            if !wanted_name.is_empty()
                && !alt_name.is_empty()
                && !alt_name.contains(&wanted_name)
                && !wanted_name.contains(&alt_name)
            {
                continue;
            }
            let src = src_of(img);
            if !src.is_empty() {
                return src;
            }
        }
    }
    String::new()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct PhPagination {
    has_next: bool,
    max_visible_page: i64,
}

fn parse_pornhub_pagination(
    tree: ElementRef<'_>,
    html: &str,
    items_len: usize,
) -> Option<PhPagination> {
    let pag_sel = parse_selector("div.pagination3, .pagination3");
    if let Some(pag_node) = pag_sel.as_ref().and_then(|sel| tree.select(sel).next()) {
        let mut max_visible_page = 1_i64;
        if let Some(num_sel) = parse_selector("li.page_number a, li.page_current") {
            for node in pag_node.select(&num_sel) {
                let text = element_text(node);
                let trimmed = text.trim();
                if !trimmed.is_empty()
                    && trimmed.bytes().all(|b| b.is_ascii_digit())
                    && let Ok(num) = trimmed.parse::<i64>()
                    && num > max_visible_page
                {
                    max_visible_page = num;
                }
                if let Some(href) = node.attr("href") {
                    let query = parse_query_map(href);
                    if let Some(page_str) = query.get("page")
                        && !page_str.is_empty()
                        && page_str.bytes().all(|b| b.is_ascii_digit())
                        && let Ok(num) = page_str.parse::<i64>()
                        && num > max_visible_page
                    {
                        max_visible_page = num;
                    }
                }
            }
        }
        let mut has_next = false;
        if let Some(next_sel) = parse_selector("li.page_next") {
            let link_sel = parse_selector("a");
            for next_li in pag_node.select(&next_sel) {
                let classes = next_li.attr("class").unwrap_or("");
                let disabled = classes
                    .split_whitespace()
                    .any(|cls| cls.eq_ignore_ascii_case("disabled"));
                if disabled {
                    continue;
                }
                let href = link_sel
                    .as_ref()
                    .and_then(|sel| next_li.select(sel).next())
                    .and_then(|a| a.attr("href"))
                    .unwrap_or("")
                    .trim();
                if !href.is_empty() {
                    has_next = true;
                    let query = parse_query_map(href);
                    if let Some(page_str) = query.get("page")
                        && !page_str.is_empty()
                        && page_str.bytes().all(|b| b.is_ascii_digit())
                        && let Ok(num) = page_str.parse::<i64>()
                        && num > max_visible_page
                    {
                        max_visible_page = num;
                    }
                    break;
                }
            }
        }
        return Some(PhPagination {
            has_next,
            max_visible_page,
        });
    }

    if items_len > 0 && items_len < 32 {
        let info_selectors: Vec<String> = [
            "div.showingInfo",
            ".showingInfo",
            "div.showingCounter",
            ".showingCounter",
        ]
        .iter()
        .map(|s| (*s).to_owned())
        .collect();
        if select_one(tree, &info_selectors).is_some() || html.contains("page_params.lazyLoad") {
            return Some(PhPagination {
                has_next: false,
                max_visible_page: 1,
            });
        }
    }
    None
}

struct ParsedListPage {
    items: Option<Vec<VideoCard>>,
    avatar_url: String,
    display_name: String,
    subscribe_action: Option<SubscribeAction>,
    pagination: Option<PhPagination>,
}

fn parse_list_page(
    html: &str,
    selectors: &SelectorSettings,
    target_type: Option<&str>,
    profile_username: Option<&str>,
    want_profile: bool,
    want_subscribe: bool,
) -> ParsedListPage {
    if html.is_empty() {
        return ParsedListPage {
            items: None,
            avatar_url: String::new(),
            display_name: String::new(),
            subscribe_action: None,
            pagination: None,
        };
    }
    let document = parse_document(html);
    let tree = document.root_element();
    let items = extract_video_cards(tree, selectors, target_type);
    if items.is_empty() {
        let mut recognized: Vec<String> = selectors.split_list("list_page_main_containers");
        recognized.extend(BUILTIN_MAIN_CONTAINERS.iter().map(|s| (*s).to_owned()));
        recognized.extend(EMPTY_LIST_STATE_SELECTORS.iter().map(|s| (*s).to_owned()));
        recognized.extend(
            [
                "div.profileVids",
                "#profileContent",
                "img#getAvatar",
                "[data-subscribe-url]",
            ]
            .iter()
            .map(|s| (*s).to_owned()),
        );
        if select_one(tree, &recognized).is_none() {
            return ParsedListPage {
                items: None,
                avatar_url: String::new(),
                display_name: String::new(),
                subscribe_action: None,
                pagination: None,
            };
        }
    }
    let pagination = parse_pornhub_pagination(tree, html, items.len());
    ParsedListPage {
        items: Some(items),
        avatar_url: if want_profile {
            extract_target_avatar(html, profile_username)
        } else {
            String::new()
        },
        display_name: if want_profile {
            extract_target_display_name(html, profile_username)
        } else {
            String::new()
        },
        subscribe_action: if want_subscribe {
            extract_subscribe_action(html)
        } else {
            None
        },
        pagination,
    }
}

fn build_paged_url(initial_url: &str, page_num: i64) -> String {
    if page_num <= 1 {
        return initial_url.to_owned();
    }
    let Ok(mut parsed) = url::Url::parse(initial_url) else {
        return initial_url.to_owned();
    };
    let mut pairs: Vec<(String, String)> = parsed
        .query_pairs()
        .map(|(key, value)| (key.into_owned(), value.into_owned()))
        .collect();
    let mut replaced = false;
    for (key, value) in &mut pairs {
        if key == "page" {
            *value = page_num.to_string();
            replaced = true;
            break;
        }
    }
    if !replaced {
        pairs.push(("page".to_owned(), page_num.to_string()));
    }
    let query = crate::parsers::util::urlencode(pairs);
    parsed.set_query(Some(&query));
    parsed.to_string()
}

pub async fn scan_list_pages(
    ctx: &TaskHttpContext,
    initial_url: &str,
    selectors: &SelectorSettings,
    options: ScanListOptions,
) -> Vec<ListedVideo> {
    if is_xhamster_url(Some(initial_url)) {
        return scan_xhamster_list_pages(ctx, initial_url, &options).await;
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
    let mut explicit_remaining: Vec<i64> = explicit_pages.clone().unwrap_or_default();
    let mut next_natural_page: i64 = 1;
    let prefetch_size = options.page_concurrency.max(1);

    let mut collected: Vec<ListedVideo> = Vec::new();
    let mut seen_all_vkeys: BTreeSet<String> = BTreeSet::new();
    let skip_set: BTreeSet<String> = options.skip_vkeys.clone().unwrap_or_default();
    let mut pages_scanned: usize = 0;
    let mut end_reached = false;
    let mut any_batch_failed = false;
    let mut known_upper_bound: i64 = 0;
    let mut exact_last_page: Option<i64> = None;
    let mut seen_pagination = false;
    let mut page1_has_next = false;
    let mut highest_non_empty_page: i64 = 0;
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

    let report_error = |page: i64, reason: &str| {
        let message = format!("[PornHub 扫描] 列表第 {page} 页: {reason}");
        ctx.emit("WARNING", &message);
        if let Some(callback) = &options.on_error {
            callback(message);
        }
    };

    while !end_reached && !ctx.is_cancelled() {
        let batch_pages: Vec<i64> = if !is_natural {
            if explicit_remaining.is_empty() {
                break;
            }
            let take = prefetch_size.min(explicit_remaining.len());
            explicit_remaining.drain(..take).collect()
        } else {
            if exact_last_page.is_some_and(|last| next_natural_page > last) {
                break;
            }
            let batch_size = if next_natural_page == 1 {
                1
            } else {
                let mut safe_end = known_upper_bound;
                if !options.catch_up
                    && page1_has_next
                    && let Some(hint) = hint_pages
                {
                    safe_end = safe_end.max(hint);
                }
                if let Some(last) = exact_last_page {
                    safe_end = safe_end.min(last);
                }
                if next_natural_page <= safe_end {
                    ((safe_end - next_natural_page + 1) as usize).min(prefetch_size)
                } else if seen_pagination {
                    prefetch_size.min(2)
                } else if let Some(hint) = hint_pages {
                    if next_natural_page <= hint {
                        ((hint - next_natural_page + 1) as usize).min(prefetch_size)
                    } else {
                        prefetch_size.min(2)
                    }
                } else {
                    prefetch_size
                }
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
        let timeout = options.timeout;
        let page_results: Vec<(i64, String, Result<PowFetchResult, TaskHttpError>)> =
            futures_util::future::join_all(batch_pages.into_iter().map(|page_num| {
                let active_url = active_url_snapshot.clone();
                async move {
                    let page_url = build_paged_url(&active_url, page_num);
                    ctx.emit(
                        "INFO",
                        &format!("[PornHub 扫描] 正在扫描列表第 {page_num} 页: {page_url}"),
                    );
                    let fetch_options = FetchOptions::get()
                        .timeout_secs(timeout.max(5.0))
                        .log_label(format!("PornHub 列表第 {page_num} 页"));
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
                    &format!("[PornHub 扫描] 第 {current_page} 页返回 404，已到达末页。"),
                );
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
                report_error(current_page, "页面要求重新登录");
                batch_failed = true;
                continue;
            }
            if is_off_target_redirect(
                initial_url,
                &response.final_url,
                effective_target_type.as_deref(),
            ) {
                if current_page > 1 && is_natural {
                    ctx.emit(
                        "INFO",
                        &format!(
                            "[PornHub 扫描] 第 {current_page} 页重定向至非目标页面 {}，判定为末页。",
                            response.final_url
                        ),
                    );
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
            let final_query = parse_query_map(&response.final_url);
            let mut page_mismatch = false;
            if let Some(page_str) = final_query.get("page") {
                if !page_str.is_empty() && page_str.bytes().all(|b| b.is_ascii_digit()) {
                    if page_str.parse::<i64>().ok() != Some(current_page) {
                        page_mismatch = true;
                    }
                } else if !response.final_url.to_lowercase().contains("page=") && current_page > 1 {
                    page_mismatch = true;
                }
            } else if !response.final_url.to_lowercase().contains("page=") && current_page > 1 {
                page_mismatch = true;
            }
            if page_mismatch {
                ctx.emit(
                    "INFO",
                    &format!(
                        "[PornHub 扫描] 第 {current_page} 页重定向至 {}，判定为末页。",
                        response.final_url
                    ),
                );
                if is_natural {
                    end_reached = true;
                    break;
                }
                report_error(current_page, "上游重定向，没有返回指定页");
                continue;
            }
            if !canonical_notified
                && let Some((canon_type, canon_user)) = extract_canonical_target_from_url(
                    &response.final_url,
                    effective_target_type.as_deref(),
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
                let type_changed = matches!(req_type.as_str(), "model" | "pornstar")
                    && matches!(canon_type.as_str(), "model" | "pornstar")
                    && canon_type != req_type;
                if user_changed || type_changed {
                    effective_target_type = Some(canon_type.clone());
                    effective_profile_username = Some(canon_user.clone());
                    active_list_url =
                        build_target_list_url(Some(&canon_user), &canon_type, "pornhub", false);
                    if let Some(callback) = &options.on_canonical_target {
                        callback(canon_type, canon_user).await;
                    }
                }
            }
            let want_profile = options.on_profile.is_some() && !profile_found;
            let want_subscribe = options.on_subscribe_action.is_some() && !subscribe_notified;
            let referer = if response.final_url.is_empty() {
                page_url
            } else {
                response.final_url.clone()
            };
            let parsed = parse_list_page(
                &response.text,
                selectors,
                effective_target_type.as_deref(),
                effective_profile_username.as_deref(),
                want_profile,
                want_subscribe,
            );
            let Some(raw_items) = parsed.items else {
                report_error(current_page, "页面结构异常或未识别");
                batch_failed = true;
                if is_natural {
                    end_reached = true;
                    break;
                }
                continue;
            };
            if want_profile && (!parsed.avatar_url.is_empty() || !parsed.display_name.is_empty()) {
                profile_found = true;
                if let Some(callback) = &options.on_profile {
                    callback(parsed.avatar_url, parsed.display_name).await;
                }
            }
            if want_subscribe && let Some(action) = parsed.subscribe_action {
                subscribe_notified = true;
                if let Some(callback) = &options.on_subscribe_action {
                    callback(action, referer).await;
                }
            }
            if raw_items.is_empty() {
                if is_natural && current_page == 1 {
                    if effective_target_type.as_deref() == Some("favorites") {
                        ctx.emit(
                            "WARNING",
                            "[PornHub 扫描] Favorites 首页为空，可能无收藏、未公开或 Cookie 无权访问。",
                        );
                    } else {
                        ctx.emit("WARNING", "[PornHub 扫描] 列表首页未找到视频项。");
                    }
                }
                if is_natural {
                    end_reached = true;
                    break;
                }
                if !specific_map.is_empty() {
                    report_error(current_page, "未找到指定的视频位置");
                }
                continue;
            }
            let mut added_this_page = 0usize;
            let mut new_unique_on_page = 0usize;
            let total_on_page = raw_items.len() as i64;
            if current_page > highest_non_empty_page {
                highest_non_empty_page = current_page;
            }
            if let Some(pag) = parsed.pagination {
                seen_pagination = true;
                if current_page == 1 && pag.has_next {
                    page1_has_next = true;
                }
                if pag.max_visible_page > known_upper_bound {
                    known_upper_bound = pag.max_visible_page;
                }
                if is_natural && !pag.has_next {
                    exact_last_page = Some(current_page);
                }
            }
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
            for (idx, (vkey, url, title, published_at, duration_seconds)) in
                raw_items.iter().enumerate()
            {
                let item_idx = idx as i64 + 1;
                if let Some(indices) = specific_map.get(&current_page)
                    && !indices.contains(&(item_idx - 1))
                {
                    continue;
                }
                if seen_all_vkeys.contains(vkey) {
                    continue;
                }
                seen_all_vkeys.insert(vkey.clone());
                new_unique_on_page += 1;
                if skip_set.contains(vkey) || known_on_page.contains(vkey) {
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
            ctx.emit(
                "INFO",
                &format!(
                    "[PornHub 扫描] 第 {current_page} 页解析到 {total_on_page} 个视频，筛选后待处理 {added_this_page} 个。"
                ),
            );
            if let Some(callback) = &options.on_page_progress {
                callback(current_page, total_on_page, collected.len() as i64);
            }
            if is_natural && exact_last_page.is_some_and(|last| current_page >= last) {
                end_reached = true;
                break;
            }
            if is_natural && current_page > 1 && new_unique_on_page == 0 {
                ctx.emit(
                    "INFO",
                    &format!("[PornHub 扫描] 第 {current_page} 页无新增唯一视频，结束扫描。"),
                );
                end_reached = true;
                break;
            }
            if options.catch_up
                && !batch_failed
                && let Some(last) = raw_items.last()
                && (skip_set.contains(&last.0) || known_on_page.contains(&last.0))
            {
                ctx.emit(
                    "INFO",
                    &format!("[PornHub 扫描] 第 {current_page} 页已衔接已知视频，结束补扫。"),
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
    if is_natural
        && !options.catch_up
        && !any_batch_failed
        && !ctx.is_cancelled()
        && highest_non_empty_page > 0
        && let Some(callback) = &options.on_pages_discovered
    {
        callback(highest_non_empty_page).await;
    }
    collected
}
