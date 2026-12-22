//! xHamster parser: URL decryption, `window.initials` extraction, HLS parsing,
//! and video detail resolution.
//!
//! Semantic port of the video/crypto/decryption portions of
//! `backend/app/parsers/xhamster.py`.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::{LazyLock, Mutex};

use base64::Engine;
use regex::Regex;
use serde_json::{Map, Value};

use crate::parsers::client::{FetchOptions, TaskHttpContext};
use crate::parsers::pornhub::video::{
    DetailFetchOptions, MediaSource, VideoDetail, matches_keywords, select_best_mp4_option,
};
use crate::parsers::urls::is_media_url;
use crate::parsers::util::{basename, urljoin};
use crate::parsers::xhamster::url::{
    XH_ORIGIN, extract_xhamster_viewkey, parse_xhamster_target_from_url,
};
use crate::services::filename::normalize_published_date;
use crate::services::hls::{HlsMediaPlaylistClass, classify_hls_media_playlist};

static XH_HEX_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"\A[0-9a-fA-F]+\z").expect("hex regex"));
static XH_PRINTABLE_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"\A[\x20-\x7E]+\z").expect("printable regex"));
static XH_SUBDOMAIN_LABEL_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"\A[a-zA-Z0-9-]+\z").expect("subdomain regex"));
static XH_XPLAYER_SCRIPT_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r#"(?i)<script\b[^>]*\bsrc=["']([^"']*xplayer[^"']*\.js(?:\?[^"']*)?)["']"#)
        .expect("xplayer script regex")
});
static XH_QUOTED_B64_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r#"["']([A-Za-z0-9+/=_-]{100,400})["']"#).expect("quoted b64 regex")
});
static XH_RAW_CFG_JSON_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r#"\{[^{}]*"table"\s*:\s*"[^"]{64}"[^{}]*\}"#).expect("raw cfg json regex")
});
static XH_INITIALS_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"window\.initials\s*=\s*\{").expect("initials regex"));
static XH_RESOLUTION_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?i)RESOLUTION\s*=\s*(\d+)\s*x\s*(\d+)").expect("resolution regex")
});
static XH_BANDWIDTH_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?i)(?:AVERAGE-)?BANDWIDTH\s*=\s*(\d+)").expect("bandwidth regex")
});
static XH_CODECS_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r#"(?i)CODECS\s*=\s*"([^"]+)""#).expect("codecs regex"));
static HLS_ATTRIBUTE_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r#"(?:^|,)\s*([A-Z0-9-]+)\s*=\s*(?:"([^"]*)"|([^,]*))"#)
        .expect("hls attribute regex")
});
static QUALITY_DIGITS_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"(\d{3,4})").expect("quality digits regex"));

static AVATAR_USER_ID_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?i)/(\d{1,4})/(\d{3})/(\d{3})/avatar").expect("avatar user id regex")
});
static TITLE_SUFFIX_XHAMSTER_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"(?i)\s*[-|]\s*xhamster.*$").expect("xhamster suffix regex"));
static TITLE_SUFFIX_PORN_VIDEOS_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"(?i)\s+porn\s+videos?$").expect("porn videos suffix regex"));

const DEFAULT_V2_TABLE: &str = "mK5kEwoGMevnTQcqLdYz-jt394J6xy_10hSIPAROBW8lCUrZiHVDp2gNufsbX7aF";
const DEFAULT_V2_KEY: u32 = 1237489019;
const XH_SCRIPT_CACHE_MAX: usize = 16;

/// Detail error for xHamster videos whose only source is an HLS master with
/// separate audio tracks. The site playback proxy can mux these streams, but
/// the downloader cannot, so download context must not hand out a URL that
/// is guaranteed to fail in the HLS downloader.
pub const XH_SEPARATE_AUDIO_DOWNLOAD_UNSUPPORTED: &str =
    "当前视频仅提供独立音轨 HLS 源，暂不支持下载（仅支持站内播放）";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct XhCipherConfig {
    pub config_id: i64,
    pub key: u32,
    pub table: String,
    pub order: [usize; 6],
    pub lookup: HashMap<char, usize>,
}

pub fn build_xh_v2_config(
    config_id: i64,
    key: u32,
    table: &str,
    order: [usize; 6],
) -> XhCipherConfig {
    let lookup = table
        .chars()
        .enumerate()
        .map(|(idx, ch)| (ch, idx))
        .collect();
    XhCipherConfig {
        config_id,
        key,
        table: table.to_owned(),
        order,
        lookup,
    }
}

static DEFAULT_XH_V2_CONFIG: LazyLock<XhCipherConfig> =
    LazyLock::new(|| build_xh_v2_config(1, DEFAULT_V2_KEY, DEFAULT_V2_TABLE, [4, 5, 1, 0, 2, 3]));

pub fn default_xh_v2_config() -> XhCipherConfig {
    DEFAULT_XH_V2_CONFIG.clone()
}

struct XhV2State {
    active: XhCipherConfig,
    script_cache: HashMap<String, Option<XhCipherConfig>>,
}

static XH_V2_STATE: LazyLock<Mutex<XhV2State>> = LazyLock::new(|| {
    Mutex::new(XhV2State {
        active: DEFAULT_XH_V2_CONFIG.clone(),
        script_cache: HashMap::new(),
    })
});
static XH_REFRESH_LOCK: LazyLock<tokio::sync::Mutex<()>> =
    LazyLock::new(|| tokio::sync::Mutex::new(()));

pub fn active_xh_v2_config() -> XhCipherConfig {
    XH_V2_STATE
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .active
        .clone()
}

pub fn set_active_xh_v2_config(config: XhCipherConfig) {
    XH_V2_STATE.lock().unwrap_or_else(|e| e.into_inner()).active = config;
}

pub fn xh_script_config_cache_contains(url: &str) -> bool {
    XH_V2_STATE
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .script_cache
        .contains_key(url)
}

pub fn xh_script_config_cache_clear() {
    XH_V2_STATE
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .script_cache
        .clear();
}

// ---------------------------------------------------------------------------
// 7-PRNG Hex URL decryption
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
pub struct Prng {
    algo: u8,
    i: u32,
}

pub fn prng_bytes(algo: u8, seed: u32) -> Result<Prng, String> {
    if !(1..=7).contains(&algo) {
        return Err(format!("Unknown xHamster algoId: {algo}"));
    }
    Ok(Prng { algo, i: seed })
}

impl Iterator for Prng {
    type Item = u8;

    fn next(&mut self) -> Option<Self::Item> {
        let value = match self.algo {
            1 => {
                self.i = self.i.wrapping_mul(1664525).wrapping_add(0x3C6E_F35F);
                self.i & 0xFF
            }
            2 => {
                self.i ^= self.i << 13;
                self.i ^= self.i >> 17;
                self.i ^= self.i << 5;
                self.i & 0xFF
            }
            3 => {
                self.i = self.i.wrapping_add(0x9E37_79B9);
                let mut e = self.i;
                e ^= e >> 16;
                e = e.wrapping_mul(0x85EB_CA77);
                e ^= e >> 13;
                e = e.wrapping_mul(0xC2B2_AE3D);
                e ^= e >> 16;
                e & 0xFF
            }
            4 => {
                self.i = self.i.wrapping_add(0x6D2B_79F5);
                let mut e = self.i.rotate_left(7);
                e = e.wrapping_add(0x9E37_79B9);
                e ^= e >> 11;
                e = e.wrapping_mul(0x27D4_EB2D);
                e & 0xFF
            }
            5 => {
                self.i ^= self.i << 7;
                self.i ^= self.i >> 9;
                self.i ^= self.i << 8;
                self.i = self.i.wrapping_add(0xA5A5_A5A5);
                self.i & 0xFF
            }
            6 => {
                self.i = self.i.wrapping_mul(0x2C92_77B5).wrapping_add(0xAC56_4B05);
                ((self.i ^ (self.i >> 18)) >> ((self.i >> 27) & 31)) & 0xFF
            }
            7 => {
                self.i = self.i.wrapping_add(0x9E37_79B9);
                let mut e = self.i ^ (self.i << 5);
                e = e.wrapping_mul(0x7FEB_352D);
                e ^= e >> 15;
                e = e.wrapping_mul(0x846C_A68B);
                e & 0xFF
            }
            _ => 0,
        };
        Some(value as u8)
    }
}

/// Decode a full hex-obfuscated xHamster string (legacy `oY`).
pub fn decode_xhamster_hex(encoded: &str) -> Option<String> {
    let length = encoded.len();
    if length < 12 || !length.is_multiple_of(2) || !XH_HEX_RE.is_match(encoded) {
        return None;
    }
    let raw = hex::decode(encoded).ok()?;
    if raw.len() < 6 {
        return None;
    }
    let algo = raw[0];
    if !(1..=7).contains(&algo) {
        return None;
    }
    let seed = u32::from_le_bytes([raw[1], raw[2], raw[3], raw[4]]);
    let generator = prng_bytes(algo, seed).ok()?;
    let out: Vec<u8> = raw[5..]
        .iter()
        .zip(generator)
        .map(|(byte, key)| byte ^ key)
        .collect();
    let decoded = match String::from_utf8(out.clone()) {
        Ok(text) => text,
        Err(_) => out.iter().map(|&byte| byte as char).collect::<String>(),
    };
    if !decoded.is_empty() && XH_PRINTABLE_RE.is_match(&decoded) {
        Some(decoded)
    } else {
        None
    }
}

// ---------------------------------------------------------------------------
// v2 Custom-Base64 + 6-PRNG URL decryption & xplayerRev rewriting
// ---------------------------------------------------------------------------

pub fn rotl32(value: u32, shift: u32) -> u32 {
    let n = shift & 31;
    let v = value;
    if n == 0 { v } else { v.rotate_left(n) }
}

pub fn prng_v2_step(algo: usize, state: u32) -> (u32, u8) {
    let t = state;
    match algo {
        0 => {
            let e = t.wrapping_add(0x8164_D35D);
            let n = (e ^ (e >> 15)).wrapping_mul(0x37C8_2373);
            let o = (n ^ (n >> 13)).wrapping_mul(0x0A49_55D1);
            (e, ((o ^ (o >> 16)) & 0xFF) as u8)
        }
        1 => {
            let e = t.wrapping_mul(0xC256_9A5D).wrapping_add(0x0299_B133);
            let shift = ((e >> 28) + 8) & 31;
            (e, (((e ^ (e >> 17)) >> shift) & 0xFF) as u8)
        }
        2 => {
            let e = t.wrapping_add(0x697D_0BB7);
            let n = e ^ (e << 7);
            let m = (n ^ (n >> 11)).wrapping_mul(0xFB43_A483);
            (e, ((m >> 19) & 0xFF) as u8)
        }
        3 => {
            let e = t.wrapping_add(0xE593_9839);
            let n = (rotl32(e, 11) ^ e).wrapping_add(0x2965_C351);
            let m = (n ^ (n >> 12)).wrapping_mul(0x0228_CE65);
            (e, ((m >> 21) & 0xFF) as u8)
        }
        4 => {
            let e = t.wrapping_mul(0xAADA_D1E9).wrapping_add(0xEC5E_86A1);
            let rotated = rotl32(e ^ (e >> 13), 32 - (e >> 27));
            (e, (rotated & 0xFF) as u8)
        }
        _ => {
            let e = t.wrapping_add(0xA645_B893);
            let n = e.wrapping_mul(0x6A07_7C9D);
            let o = (n ^ (n >> 16)).wrapping_mul(0xD6EA_4269);
            let combined = (o ^ (o >> 12)).wrapping_add(e >> 7);
            (e, ((combined >> 8) & 0xFF) as u8)
        }
    }
}

pub fn decode_xhamster_v2(encoded: &str, config: Option<&XhCipherConfig>) -> Option<String> {
    let chars: Vec<char> = encoded.chars().collect();
    let length = chars.len();
    if length == 0 || length % 4 == 1 {
        return None;
    }
    let default_cfg = default_xh_v2_config();
    let cfg = config.unwrap_or(&default_cfg);
    let mut raw: Vec<u8> = Vec::new();
    for pos in (0..length).step_by(4) {
        let chunk: &[char] = &chars[pos..(pos + 4).min(length)];
        let chunk_len = chunk.len();
        let mut acc: u32 = 0;
        for ch in chunk {
            let idx = *cfg.lookup.get(ch)? as u32;
            acc = (acc << 6) | idx;
        }
        for _ in chunk_len..4 {
            acc <<= 6;
        }
        for j in 0..chunk_len.saturating_sub(1) {
            let shift = 16usize.saturating_sub(8 * j);
            raw.push(((acc >> shift) & 0xFF) as u8);
        }
    }
    if raw.len() <= 5 {
        return None;
    }
    let body_len = raw.len() - 4;
    let footer = u32::from_le_bytes([
        raw[body_len],
        raw[body_len + 1],
        raw[body_len + 2],
        raw[body_len + 3],
    ]);
    let a = footer ^ cfg.key;
    let algo = cfg.order[(((a.wrapping_mul(0xE898_0BA3)) >> 16) % 6) as usize];
    let mut state = a.wrapping_add(cfg.key);
    let mut dec = Vec::with_capacity(body_len);
    for &byte in &raw[..body_len] {
        let (next_state, kb) = prng_v2_step(algo, state);
        state = next_state;
        dec.push(byte ^ kb);
    }
    let payload = &dec[..body_len - 1];
    if payload.is_empty() || !payload.iter().all(|&b| (32..=126).contains(&b)) {
        return None;
    }
    let last = dec[body_len - 1];
    let mut checksum = cfg.key;
    for &byte in payload {
        checksum = (checksum ^ u32::from(byte)).wrapping_mul(0x7B18_FB91);
    }
    if ((checksum >> 24) & 0xFF) as u8 != last {
        return None;
    }
    String::from_utf8(payload.to_vec()).ok()
}

pub fn parse_xh_v2_config_dict(value: &Value) -> Option<XhCipherConfig> {
    let data = value.as_object()?;
    let key_value = data.get("key")?;
    let key_i64 = if key_value.is_boolean() {
        return None;
    } else {
        key_value.as_i64()?
    };
    let table = data.get("table")?.as_str()?;
    if table.chars().count() != 64 {
        return None;
    }
    let unique: HashSet<char> = table.chars().collect();
    if unique.len() != 64 {
        return None;
    }
    let order_value = data.get("order")?.as_array()?;
    if order_value.len() != 6 {
        return None;
    }
    let mut order = [0usize; 6];
    for (idx, item) in order_value.iter().enumerate() {
        if item.is_boolean() {
            return None;
        }
        let number = item.as_i64()?;
        if !(0..=5).contains(&number) {
            return None;
        }
        order[idx] = number as usize;
    }
    let cfg_id = data
        .get("id")
        .filter(|value| !value.is_boolean())
        .and_then(Value::as_i64)
        .unwrap_or(0);
    Some(build_xh_v2_config(cfg_id, key_i64 as u32, table, order))
}

const JS_OBF_ALPHABET: &str = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789+/=";

pub fn decode_js_obfuscator_b64(token: &str) -> Option<String> {
    let mut out = Vec::new();
    let mut acc = 0u32;
    for (i, ch) in token.chars().enumerate() {
        let n = JS_OBF_ALPHABET.find(ch)? as u32;
        if i & 3 != 0 {
            acc = (acc << 6) | n;
            let shift = ((-2i32 * (i as i32 + 1)) & 6) as u32;
            out.push(((acc >> shift) & 0xFF) as u8);
        } else {
            acc = n;
        }
    }
    String::from_utf8(out).ok()
}

/// Locate the v2 cipher config JSON (`{id, key, table, order}`) inside an
/// `xplayer.js` bundle.
pub fn extract_xhamster_v2_config_from_js(js_text: &str) -> Option<XhCipherConfig> {
    if js_text.is_empty() {
        return None;
    }
    let mut regions: Vec<&str> = Vec::new();
    for marker in ["0xe8980ba3", "0x7b18fb91"] {
        if let Some(idx) = js_text.find(marker) {
            let mut start = idx.saturating_sub(8192);
            while start > 0 && !js_text.is_char_boundary(start) {
                start -= 1;
            }
            let mut end = (idx + 8192).min(js_text.len());
            while end > start && !js_text.is_char_boundary(end) {
                end -= 1;
            }
            regions.push(&js_text[start..end]);
        }
    }
    regions.push(js_text);
    let mut seen_tokens: HashSet<String> = HashSet::new();
    for region in regions {
        for raw_match in XH_RAW_CFG_JSON_RE.find_iter(region) {
            if let Ok(parsed) = serde_json::from_str::<Value>(raw_match.as_str())
                && let Some(cfg) = parse_xh_v2_config_dict(&parsed)
            {
                return Some(cfg);
            }
        }
        for capture in XH_QUOTED_B64_RE.captures_iter(region) {
            let token = &capture[1];
            if !seen_tokens.insert(token.to_owned()) {
                continue;
            }
            let mut candidates: Vec<String> = Vec::new();
            let swapped = decode_js_obfuscator_b64(token);
            if let Some(swapped) = &swapped {
                candidates.push(swapped.clone());
            }
            let padded_len = token.len() + ((4 - token.len() % 4) % 4);
            let mut padded = String::with_capacity(padded_len + 4);
            padded.push_str(token);
            while !padded.len().is_multiple_of(4) {
                padded.push('=');
            }
            let cleaned: String = padded
                .chars()
                .filter(|ch| ch.is_ascii_alphanumeric() || matches!(ch, '+' | '/' | '='))
                .collect();
            if let Ok(decoded_bytes) =
                base64::engine::general_purpose::STANDARD.decode(cleaned.as_bytes())
                && let Ok(std_dec) = String::from_utf8(decoded_bytes)
                && !std_dec.is_empty()
                && swapped.as_deref() != Some(std_dec.as_str())
            {
                candidates.push(std_dec);
            }
            for decoded in candidates {
                if !decoded.starts_with('{') || !decoded.contains("\"table\"") {
                    continue;
                }
                if let Ok(parsed) = serde_json::from_str::<Value>(&decoded)
                    && let Some(cfg) = parse_xh_v2_config_dict(&parsed)
                {
                    return Some(cfg);
                }
            }
        }
    }
    None
}

pub fn extract_xplayer_script_urls(html: &str) -> Vec<String> {
    if html.is_empty() {
        return Vec::new();
    }
    let mut urls = Vec::new();
    let mut seen = HashSet::new();
    for capture in XH_XPLAYER_SCRIPT_RE.captures_iter(html) {
        let decoded = html_escape::decode_html_entities(&capture[1]);
        let mut raw = decoded.trim().to_owned();
        if raw.is_empty() {
            continue;
        }
        if raw.starts_with("//") {
            raw = format!("https:{raw}");
        } else if raw.starts_with('/') {
            raw = format!("{XH_ORIGIN}{raw}");
        }
        let low = raw.to_lowercase();
        if low.contains("/locales/") || seen.contains(&raw) {
            continue;
        }
        if is_media_url(&raw, "xhamster") {
            seen.insert(raw.clone());
            urls.push(raw);
        }
    }
    urls
}

pub async fn refresh_xhamster_v2_config_from_html(
    ctx: &TaskHttpContext,
    html: &str,
    referer: &str,
    timeout: f64,
) -> Option<XhCipherConfig> {
    let script_urls = extract_xplayer_script_urls(html);
    if script_urls.is_empty() {
        return None;
    }
    let _guard = XH_REFRESH_LOCK.lock().await;
    for script_url in script_urls.iter().take(2) {
        let cached_entry = {
            let state = XH_V2_STATE.lock().unwrap_or_else(|e| e.into_inner());
            state.script_cache.get(script_url).cloned()
        };
        if let Some(cached) = cached_entry {
            if let Some(cfg) = cached {
                set_active_xh_v2_config(cfg.clone());
                return Some(cfg);
            }
            continue;
        }
        let mut headers = BTreeMap::new();
        headers.insert("Referer".to_owned(), xh_headers_referer(referer));
        headers.insert("Accept-Language".to_owned(), "en-US,en;q=0.9".to_owned());
        let options = FetchOptions::get()
            .headers(headers)
            .timeout_secs(timeout)
            .max_retries(1)
            .log_label("xHamster xplayer.js 密钥配置");
        let response = match ctx.fetch_with_pow(script_url, options).await {
            Ok(response) => response,
            Err(_) => continue,
        };
        if response.status_code >= 400 || response.text.is_empty() {
            continue;
        }
        let cfg = extract_xhamster_v2_config_from_js(&response.text);
        {
            let mut state = XH_V2_STATE.lock().unwrap_or_else(|e| e.into_inner());
            if state.script_cache.len() >= XH_SCRIPT_CACHE_MAX {
                state.script_cache.clear();
            }
            state.script_cache.insert(script_url.clone(), cfg.clone());
            if let Some(cfg) = &cfg {
                state.active = cfg.clone();
            }
        }
        if cfg.is_some() {
            return cfg;
        }
    }
    None
}

pub fn xh_headers_referer(referer: &str) -> String {
    if referer.is_empty() {
        format!("{XH_ORIGIN}/")
    } else {
        referer.to_owned()
    }
}

pub fn xh_headers(referer: &str) -> BTreeMap<String, String> {
    let mut headers = BTreeMap::new();
    headers.insert("Referer".to_owned(), xh_headers_referer(referer));
    headers.insert("Accept-Language".to_owned(), "en-US,en;q=0.9".to_owned());
    headers
}

pub type XhRevMap = BTreeMap<String, String>;

pub fn decode_xhamster_rev(raw_rev: &Value, v2_config: Option<&XhCipherConfig>) -> XhRevMap {
    if let Value::Object(map) = raw_rev {
        return map
            .iter()
            .filter_map(|(key, value)| value.as_str().map(|v| (key.clone(), v.to_owned())))
            .collect();
    }
    let Some(raw) = raw_rev.as_str() else {
        return BTreeMap::new();
    };
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return BTreeMap::new();
    }
    let mut decoded = decode_xhamster_v2(trimmed, v2_config);
    if decoded.is_none() {
        decoded = decode_xhamster_hex(trimmed);
    }
    let Some(decoded) = decoded else {
        return BTreeMap::new();
    };
    let Ok(Value::Object(map)) = serde_json::from_str::<Value>(&decoded) else {
        return BTreeMap::new();
    };
    map.iter()
        .filter_map(|(key, value)| value.as_str().map(|v| (key.clone(), v.to_owned())))
        .collect()
}

pub fn replace_url_subdomain(url: &str, subdomain: &str) -> String {
    if url.is_empty() || subdomain.is_empty() || !XH_SUBDOMAIN_LABEL_RE.is_match(subdomain) {
        return url.to_owned();
    }
    let proto_rel = url.starts_with("//");
    let work = if proto_rel {
        format!("https:{url}")
    } else {
        url.to_owned()
    };
    let Ok(mut parsed) = url::Url::parse(&work) else {
        return url.to_owned();
    };
    let Some(host) = parsed.host_str().map(str::to_owned) else {
        return url.to_owned();
    };
    let parts: Vec<&str> = host.split('.').collect();
    if parts.len() < 2 {
        return url.to_owned();
    }
    let new_host = format!("{subdomain}.{}", parts[1..].join("."));
    if parsed.set_host(Some(&new_host)).is_err() {
        return url.to_owned();
    }
    let rebuilt = parsed.to_string();
    if proto_rel {
        rebuilt
            .strip_prefix("https:")
            .unwrap_or(&rebuilt)
            .to_owned()
    } else {
        rebuilt
    }
}

pub fn apply_xhamster_rev(sources: &Value, rev_map: Option<&XhRevMap>) -> Value {
    let Some(rev_map) = rev_map else {
        return sources.clone();
    };
    if rev_map.is_empty() || !matches!(sources, Value::Object(_) | Value::Array(_)) {
        return sources.clone();
    }
    apply_rev_value(sources, rev_map, &[])
}

fn apply_rev_value(value: &Value, rev_map: &XhRevMap, path: &[String]) -> Value {
    match value {
        Value::Array(items) => Value::Array(
            items
                .iter()
                .enumerate()
                .map(|(idx, item)| {
                    let mut next_path = path.to_vec();
                    next_path.push(idx.to_string());
                    apply_rev_value(item, rev_map, &next_path)
                })
                .collect(),
        ),
        Value::Object(map) => {
            let mut out = Map::new();
            for (key, child) in map {
                let mut next_path = path.to_vec();
                next_path.push(key.clone());
                let new_child = match child {
                    Value::Object(_) | Value::Array(_) => {
                        apply_rev_value(child, rev_map, &next_path)
                    }
                    Value::String(text) if key == "url" || key == "fallback" => {
                        let mut rev_key: Option<String> = None;
                        if path.len() >= 2 {
                            let section = &path[0];
                            let codec = &path[1];
                            if section == "hls" {
                                rev_key = Some(if key == "url" {
                                    format!("hls.{codec}")
                                } else {
                                    format!("hls.{codec}.fallback")
                                });
                            } else if section == "standard" {
                                let raw_q = map.get("quality").and_then(Value::as_str);
                                let q = if let Some(raw_q) = raw_q.filter(|q| !q.is_empty()) {
                                    raw_q
                                } else {
                                    path.get(2).map(String::as_str).unwrap_or("")
                                };
                                if !q.is_empty() {
                                    rev_key = Some(format!(
                                        "standard.{codec}.{q}.{}",
                                        if key == "url" { "prime" } else { "fallback" }
                                    ));
                                }
                            }
                        }
                        if let Some(rev_key) = rev_key {
                            if let Some(sub) = rev_map.get(&rev_key).filter(|sub| !sub.is_empty()) {
                                Value::String(replace_url_subdomain(text, sub))
                            } else {
                                child.clone()
                            }
                        } else {
                            child.clone()
                        }
                    }
                    _ => child.clone(),
                };
                out.insert(key.clone(), new_child);
            }
            Value::Object(out)
        }
        other => other.clone(),
    }
}

pub fn decode_xhamster_url(value: &str, v2_config: Option<&XhCipherConfig>) -> String {
    if value.is_empty() {
        return value.to_owned();
    }
    let mut direct = decode_xhamster_v2(value, v2_config);
    if direct.is_none() {
        direct = decode_xhamster_hex(value);
    }
    if let Some(decoded) = direct {
        return if decoded.starts_with("//") {
            format!("https:{decoded}")
        } else {
            decoded
        };
    }
    let work = if value.starts_with("//") {
        format!("https:{value}")
    } else {
        value.to_owned()
    };
    let scheme_pos = work.find("://");
    let slash_pos = match scheme_pos {
        Some(pos) => work[pos + 3..].find('/').map(|idx| idx + pos + 3),
        None => work.find('/'),
    };
    if let Some(slash_pos) = slash_pos
        && slash_pos + 1 < work.len()
    {
        let start = slash_pos + 1;
        let next_slash = work[start..].find('/').map(|idx| idx + start);
        let next_comma = work[start..].find(',').map(|idx| idx + start);
        let end = match (next_slash, next_comma) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (Some(a), None) => Some(a),
            (None, Some(b)) => Some(b),
            (None, None) => None,
        };
        if let Some(end) = end
            && end > start
        {
            let segment = &work[start..end];
            let mut decoded_seg = decode_xhamster_v2(segment, v2_config);
            if decoded_seg.is_none() {
                decoded_seg = decode_xhamster_hex(segment);
            }
            if let Some(decoded_seg) = decoded_seg {
                return format!("{}{}{}", &work[..start], decoded_seg, &work[end..]);
            }
        }
    }
    work
}

pub fn decode_xhamster_sources(
    obj: &Value,
    rev_map: Option<&XhRevMap>,
    v2_config: Option<&XhCipherConfig>,
) -> Value {
    fn walk(node: &Value, v2_config: Option<&XhCipherConfig>) -> Value {
        match node {
            Value::Array(items) => {
                Value::Array(items.iter().map(|item| walk(item, v2_config)).collect())
            }
            Value::Object(map) => {
                let mut out = Map::new();
                for (key, value) in map {
                    let new_value = match value {
                        Value::Object(_) | Value::Array(_) => walk(value, v2_config),
                        Value::String(text) if key == "url" || key == "fallback" => {
                            Value::String(decode_xhamster_url(text, v2_config))
                        }
                        _ => value.clone(),
                    };
                    out.insert(key.clone(), new_value);
                }
                Value::Object(out)
            }
            other => other.clone(),
        }
    }
    let decoded = walk(obj, v2_config);
    if rev_map.is_some_and(|map| !map.is_empty()) {
        apply_xhamster_rev(&decoded, rev_map)
    } else {
        decoded
    }
}

fn is_http_url(url: &str) -> bool {
    let low = url.to_lowercase();
    low.starts_with("https://") || low.starts_with("http://")
}

pub fn has_any_raw_source_url(value: &Value) -> bool {
    match value {
        Value::Array(items) => items.iter().any(has_any_raw_source_url),
        Value::Object(map) => {
            for (key, child) in map {
                if (key == "url" || key == "fallback")
                    && child.as_str().is_some_and(|text| !text.trim().is_empty())
                {
                    return true;
                }
                if matches!(child, Value::Object(_) | Value::Array(_))
                    && has_any_raw_source_url(child)
                {
                    return true;
                }
            }
            false
        }
        _ => false,
    }
}

// ---------------------------------------------------------------------------
// window.initials JSON extraction
// ---------------------------------------------------------------------------

pub fn extract_balanced_brace(text: &str, start_idx: usize) -> Option<String> {
    if start_idx >= text.len() || !text.is_char_boundary(start_idx) {
        return None;
    }
    if !text[start_idx..].starts_with('{') {
        return None;
    }
    let mut depth = 0i64;
    let mut quote: Option<char> = None;
    let mut escaped = false;
    for (offset, ch) in text[start_idx..].char_indices() {
        if let Some(quote_ch) = quote {
            if escaped {
                escaped = false;
            } else if ch == '\\' {
                escaped = true;
            } else if ch == quote_ch {
                quote = None;
            }
            continue;
        }
        if ch == '"' || ch == '\'' {
            quote = Some(ch);
            continue;
        }
        if ch == '{' {
            depth += 1;
        } else if ch == '}' {
            depth -= 1;
            if depth == 0 {
                let end = start_idx + offset + ch.len_utf8();
                return Some(text[start_idx..end].to_owned());
            }
        }
    }
    None
}

fn extract_json_object_end(text: &str, start_idx: usize) -> Option<usize> {
    if start_idx >= text.len() || !text.is_char_boundary(start_idx) {
        return None;
    }
    if !text[start_idx..].starts_with('{') {
        return None;
    }
    let mut depth = 0i64;
    let mut in_string = false;
    let mut escaped = false;
    for (offset, ch) in text[start_idx..].char_indices() {
        if in_string {
            if escaped {
                escaped = false;
            } else if ch == '\\' {
                escaped = true;
            } else if ch == '"' {
                in_string = false;
            }
            continue;
        }
        match ch {
            '"' => in_string = true,
            '{' => depth += 1,
            '}' => {
                depth -= 1;
                if depth == 0 {
                    return Some(start_idx + offset + ch.len_utf8());
                }
            }
            _ => {}
        }
    }
    None
}

pub fn extract_xhamster_initials(html: &str) -> Option<Map<String, Value>> {
    if html.is_empty() {
        return None;
    }
    let capture = XH_INITIALS_RE.find(html)?;
    let brace_start = capture.end() - 1;
    if let Some(end) = extract_json_object_end(html, brace_start)
        && let Ok(Value::Object(map)) = serde_json::from_str::<Value>(&html[brace_start..end])
    {
        return Some(map);
    }
    let segment = extract_balanced_brace(html, brace_start)?;
    match serde_json::from_str::<Value>(&segment) {
        Ok(Value::Object(map)) => Some(map),
        _ => None,
    }
}

// ---------------------------------------------------------------------------
// Shared scalar/date/thumbnail helpers
// ---------------------------------------------------------------------------

pub fn timestamp_to_ymd(raw: Option<&Value>) -> String {
    let Some(raw) = raw else {
        return String::new();
    };
    match raw {
        Value::Null | Value::Bool(_) => String::new(),
        Value::Number(number) => {
            let ts = if let Some(int) = number.as_i64() {
                int
            } else if let Some(float) = number.as_f64() {
                if float.is_finite() {
                    float as i64
                } else {
                    return String::new();
                }
            } else {
                return String::new();
            };
            if ts > 1_000_000_000 {
                match chrono::DateTime::<chrono::Utc>::from_timestamp(ts, 0) {
                    Some(datetime) => datetime.format("%Y-%m-%d").to_string(),
                    None => String::new(),
                }
            } else {
                String::new()
            }
        }
        Value::String(text) => {
            let trimmed = text.trim();
            if trimmed.bytes().all(|b| b.is_ascii_digit())
                && trimmed.len() >= 9
                && let Ok(ts) = trimmed.parse::<i64>()
            {
                return timestamp_to_ymd(Some(&Value::Number(ts.into())));
            }
            normalize_published_date(Some(trimmed))
        }
        _ => String::new(),
    }
}

pub fn normalize_thumb_url(raw: Option<&Value>) -> String {
    match raw {
        Some(Value::Object(map)) => {
            for key in [
                "url",
                "src",
                "thumbURL",
                "thumbUrl",
                "avatarURL",
                "avatarUrl",
                "image",
                "default",
                "large",
                "medium",
            ] {
                let candidate = normalize_thumb_url(map.get(key));
                if !candidate.is_empty() {
                    return candidate;
                }
            }
            for value in map.values() {
                if value.is_string() {
                    let candidate = normalize_thumb_url(Some(value));
                    if !candidate.is_empty() {
                        return candidate;
                    }
                }
            }
            String::new()
        }
        Some(Value::String(text)) => {
            let mut url = text.trim().to_owned();
            if url.is_empty() || url.starts_with("data:") {
                return String::new();
            }
            if url.starts_with("//") {
                url = format!("https:{url}");
            } else if url.starts_with('/') {
                url = urljoin(XH_ORIGIN, &url);
            }
            if !url.starts_with("http://") && !url.starts_with("https://") {
                return String::new();
            }
            url
        }
        _ => String::new(),
    }
}

pub fn extract_user_id_from_avatar_url(url: &str) -> Option<i64> {
    let captures = AVATAR_USER_ID_RE.captures(url)?;
    let combined = format!("{}{}{}", &captures[1], &captures[2], &captures[3]);
    let uid = combined.parse::<i64>().ok()?;
    if uid > 0 { Some(uid) } else { None }
}

fn object_field<'a>(
    map: Option<&'a Map<String, Value>>,
    key: &str,
) -> Option<&'a Map<String, Value>> {
    map.and_then(|m| m.get(key)).and_then(Value::as_object)
}

fn pick_profile_dict(
    data: Option<&Map<String, Value>>,
    avatar_url: &mut String,
    display_name: &mut String,
) {
    let Some(data) = data else {
        return;
    };
    if display_name.is_empty() {
        for key in [
            "name",
            "displayName",
            "title",
            "pageTitle",
            "channelName",
            "pornstarName",
            "userName",
        ] {
            let value = crate::parsers::pornhub::video::truthy_value_string(data.get(key));
            let value = value.trim();
            if !value.is_empty()
                && !matches!(
                    value.to_lowercase().as_str(),
                    "xhamster" | "videos" | "favorites"
                )
            {
                *display_name = html_escape::decode_html_entities(value).into_owned();
                break;
            }
        }
    }
    if avatar_url.is_empty() {
        for key in [
            "imageUserAvatarUrl",
            "avatarURL",
            "avatarUrl",
            "avatarThumbUrl",
            "avatar",
            "siteLogoURL",
            "thumbURL",
            "thumbUrl",
            "imageThumbUrl",
            "logoThumbUrl",
            "imageURL",
            "imageUrl",
            "image",
            "logo",
            "photo",
            "picture",
            "icon",
        ] {
            let candidate = normalize_thumb_url(data.get(key));
            if !candidate.is_empty() {
                *avatar_url = candidate;
                break;
            }
        }
    }
}

/// Return `(avatar_url, display_name)` from xHamster `window.initials`.
pub fn extract_profile_meta_from_initials(
    initials: &Map<String, Value>,
    target_type: Option<&str>,
) -> (String, String) {
    let mut avatar_url = String::new();
    let mut display_name = String::new();
    let norm_type = target_type.unwrap_or("").trim().to_lowercase();
    if norm_type == "favorites" {
        pick_profile_dict(
            initials.get("profile").and_then(Value::as_object),
            &mut avatar_url,
            &mut display_name,
        );
        let display = if display_name.is_empty() {
            "xHamster Favorites".to_owned()
        } else {
            display_name
        };
        return (avatar_url, display);
    }

    let info_comp = object_field(Some(initials), "infoComponent");
    let layout_page = object_field(Some(initials), "layoutPage");
    let channel_landing = object_field(layout_page, "channelLandingInfoProps");

    let candidates: Vec<Option<&Map<String, Value>>> = vec![
        initials.get("profile").and_then(Value::as_object),
        initials.get("userProfile").and_then(Value::as_object),
        initials.get("profileModel").and_then(Value::as_object),
        object_field(info_comp, "pornstarTop"),
        object_field(info_comp, "displayUserModel"),
        object_field(info_comp, "pornstar"),
        object_field(info_comp, "creator"),
        object_field(info_comp, "channel"),
        object_field(info_comp, "channelModel"),
        object_field(info_comp, "user"),
        object_field(info_comp, "model"),
        object_field(info_comp, "entity"),
        info_comp,
        object_field(channel_landing, "sponsorChannel"),
        channel_landing,
        object_field(layout_page, "channel"),
        object_field(layout_page, "pornstar"),
        object_field(layout_page, "creator"),
        object_field(layout_page, "user"),
        object_field(layout_page, "entity"),
        initials.get("creator").and_then(Value::as_object),
        initials.get("pornstar").and_then(Value::as_object),
        initials.get("channel").and_then(Value::as_object),
        initials.get("user").and_then(Value::as_object),
        initials.get("entity").and_then(Value::as_object),
    ];
    for candidate in candidates {
        pick_profile_dict(candidate, &mut avatar_url, &mut display_name);
        if !avatar_url.is_empty() && !display_name.is_empty() {
            break;
        }
    }
    if !display_name.is_empty() {
        display_name = TITLE_SUFFIX_XHAMSTER_RE
            .replace_all(&display_name, "")
            .trim()
            .to_owned();
        display_name = TITLE_SUFFIX_PORN_VIDEOS_RE
            .replace_all(&display_name, "")
            .trim()
            .to_owned();
    }
    (avatar_url, display_name)
}

// ---------------------------------------------------------------------------
// HLS master playlist parsing & media extraction
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HlsVariant {
    pub url: String,
    pub height: i64,
    pub quality: String,
    pub bandwidth: u64,
    pub codecs: String,
    pub audio_url: String,
}

impl HlsVariant {
    pub fn has_separate_audio(&self) -> bool {
        !self.audio_url.is_empty()
    }
}

fn hls_attributes(line: &str) -> HashMap<String, String> {
    let mut attrs = HashMap::new();
    for capture in HLS_ATTRIBUTE_RE.captures_iter(line) {
        let key = capture[1].to_string();
        let value = capture
            .get(2)
            .map(|m| m.as_str().to_owned())
            .or_else(|| capture.get(3).map(|m| m.as_str().trim().to_owned()))
            .unwrap_or_default();
        attrs.insert(key, value);
    }
    attrs
}

fn extract_quality_in_uri(uri: &str) -> Option<String> {
    let bytes = uri.as_bytes();
    for index in 0..bytes.len() {
        if bytes[index] != b'p' && bytes[index] != b'P' {
            continue;
        }
        // Preceding digit run.
        if index < 3 {
            continue;
        }
        let mut run_start = index;
        while run_start > 0 && bytes[run_start - 1].is_ascii_digit() {
            run_start -= 1;
        }
        let run_len = index - run_start;
        if run_len != 3 && run_len != 4 {
            continue;
        }
        if run_start > 0 && !matches!(bytes[run_start - 1], b'/' | b'_' | b'.' | b'-') {
            continue;
        }
        if index + 1 < bytes.len() && !matches!(bytes[index + 1], b'.' | b'_' | b'/' | b'-') {
            continue;
        }
        return Some(uri[run_start..index].to_owned());
    }
    None
}

pub fn parse_hls_master_variants(m3u8_text: &str, base_url: &str) -> Vec<HlsVariant> {
    if m3u8_text.is_empty() || !m3u8_text.contains("#EXT-X-STREAM-INF") {
        return Vec::new();
    }
    let lines: Vec<&str> = m3u8_text
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty())
        .collect();
    let mut audio_groups: HashMap<String, String> = HashMap::new();
    for line in &lines {
        if !line.starts_with("#EXT-X-MEDIA:") {
            continue;
        }
        let attrs = hls_attributes(line.split_once(':').map(|(_, rest)| rest).unwrap_or(""));
        let group = attrs.get("GROUP-ID");
        let uri = attrs.get("URI");
        if attrs.get("TYPE").map(String::as_str) == Some("AUDIO")
            && let (Some(group), Some(uri)) = (group, uri)
            && (!audio_groups.contains_key(group)
                || attrs.get("DEFAULT").map(String::as_str) == Some("YES"))
        {
            audio_groups.insert(group.clone(), urljoin(base_url, uri));
        }
    }
    let mut variants = Vec::new();
    let mut idx = 0usize;
    while idx < lines.len() {
        let line = lines[idx];
        if let Some(attrs_str) = line.strip_prefix("#EXT-X-STREAM-INF:") {
            let mut height: i64 = 0;
            if let Some(captures) = XH_RESOLUTION_RE.captures(attrs_str) {
                height = captures[2].parse::<i64>().unwrap_or(0);
            }
            let mut bandwidth: u64 = 0;
            if let Some(captures) = XH_BANDWIDTH_RE.captures(attrs_str) {
                bandwidth = captures[1].parse::<u64>().unwrap_or(0);
            }
            let codecs = XH_CODECS_RE
                .captures(attrs_str)
                .map(|captures| captures[1].trim().to_owned())
                .unwrap_or_default();
            let mut uri = String::new();
            let mut j = idx + 1;
            while j < lines.len() {
                if !lines[j].starts_with('#') {
                    uri = lines[j].to_owned();
                    break;
                }
                j += 1;
            }
            if !uri.is_empty() {
                if height <= 0
                    && let Some(quality_height) = extract_quality_in_uri(&uri)
                {
                    height = quality_height.parse::<i64>().unwrap_or(0);
                }
                let full_uri = urljoin(base_url, &uri);
                let audio_key = hls_attributes(attrs_str)
                    .get("AUDIO")
                    .cloned()
                    .unwrap_or_default();
                variants.push(HlsVariant {
                    url: full_uri,
                    height,
                    quality: if height > 0 {
                        format!("{height}p")
                    } else {
                        String::new()
                    },
                    bandwidth,
                    codecs,
                    audio_url: audio_groups.get(&audio_key).cloned().unwrap_or_default(),
                });
            }
            idx = j + 1;
            continue;
        }
        idx += 1;
    }
    variants.sort_by_key(|variant| std::cmp::Reverse((variant.height, variant.bandwidth)));
    variants
}

pub fn extract_standard_mp4_options(sources: &Map<String, Value>) -> Vec<Map<String, Value>> {
    let Some(standard) = sources.get("standard").and_then(Value::as_object) else {
        return Vec::new();
    };
    let Some(raw_h264) = standard.get("h264").and_then(Value::as_array) else {
        return Vec::new();
    };
    let mut options = Vec::new();
    for entry in raw_h264 {
        let Some(entry_map) = entry.as_object() else {
            continue;
        };
        let raw_url = crate::parsers::pornhub::video::truthy_value_string(entry_map.get("url"))
            .trim()
            .to_owned();
        let raw_fallback =
            crate::parsers::pornhub::video::truthy_value_string(entry_map.get("fallback"))
                .trim()
                .to_owned();
        let is_direct_mp4 =
            |candidate: &str| is_http_url(candidate) && !candidate.to_lowercase().contains(".m3u8");
        let (url, fallback_url) = if is_direct_mp4(&raw_url) {
            let fb = if is_direct_mp4(&raw_fallback) {
                raw_fallback
            } else {
                String::new()
            };
            (raw_url, fb)
        } else if is_direct_mp4(&raw_fallback) {
            (raw_fallback, String::new())
        } else {
            continue;
        };
        let q_raw = crate::parsers::pornhub::video::truthy_value_string(entry_map.get("quality"))
            .trim()
            .to_owned();
        if q_raw.eq_ignore_ascii_case("auto") {
            continue;
        }
        let mut quality_digits = QUALITY_DIGITS_RE
            .captures(&q_raw)
            .map(|captures| captures[1].to_owned());
        if quality_digits.is_none() {
            let Ok(parsed) = url::Url::parse(&url) else {
                continue;
            };
            quality_digits = extract_quality_in_uri(parsed.path());
        }
        let quality_str = match quality_digits {
            Some(digits) => format!("{digits}p"),
            None => q_raw,
        };
        let mut option = Map::new();
        option.insert("videoUrl".to_owned(), Value::String(url));
        option.insert("fallbackUrl".to_owned(), Value::String(fallback_url));
        option.insert("quality".to_owned(), Value::String(quality_str));
        option.insert("format".to_owned(), Value::String("mp4".to_owned()));
        options.push(option);
    }
    options
}

pub fn extract_hls_master_candidates(
    sources: &Map<String, Value>,
    preferred_codec: &str,
) -> Vec<(String, String)> {
    let hls = sources.get("hls").and_then(Value::as_object);
    let standard = sources.get("standard").and_then(Value::as_object);

    let collect_codec = |codec: &str| -> Vec<(String, String)> {
        let mut urls: Vec<(String, String)> = Vec::new();
        let mut seen: HashSet<String> = HashSet::new();
        let mut add = |url: Option<&Value>| {
            let candidate = crate::parsers::pornhub::video::truthy_value_string(url)
                .trim()
                .to_owned();
            if is_http_url(&candidate)
                && candidate.to_lowercase().contains(".m3u8")
                && !seen.contains(&candidate)
            {
                seen.insert(candidate.clone());
                urls.push((codec.to_owned(), candidate));
            }
        };
        if let Some(entry) = hls.and_then(|map| map.get(codec)) {
            match entry {
                Value::Object(map) => {
                    add(map.get("url"));
                    add(map.get("fallback"));
                }
                Value::String(_) => add(Some(entry)),
                _ => {}
            }
        }
        if let Some(Value::Array(std_list)) = standard.and_then(|map| map.get(codec)) {
            for item in std_list {
                if let Value::Object(map) = item {
                    add(map.get("url"));
                    add(map.get("fallback"));
                }
            }
        }
        urls
    };

    let pref = if preferred_codec.trim().eq_ignore_ascii_case("av1") {
        "av1"
    } else {
        "h264"
    };
    let order = if pref == "av1" {
        ["av1", "h264"]
    } else {
        ["h264", "av1"]
    };
    let mut result = Vec::new();
    for codec in order {
        result.extend(collect_codec(codec));
    }
    result
}

// ---------------------------------------------------------------------------
// Uploader extraction
// ---------------------------------------------------------------------------

fn first_truthy_string(map: &Map<String, Value>, keys: &[&str]) -> String {
    for key in keys {
        let value = crate::parsers::pornhub::video::truthy_value_string(map.get(*key));
        if !value.is_empty() {
            return value.trim().to_owned();
        }
    }
    String::new()
}

fn simple_string(map: &Map<String, Value>, key: &str) -> String {
    crate::parsers::pornhub::video::truthy_value_string(map.get(key))
        .trim()
        .to_owned()
}

pub fn extract_xhamster_uploader(
    video_model: &Map<String, Value>,
    uploader_hint: Option<&(String, String)>,
) -> (String, String) {
    if let Some((name, target_type)) = uploader_hint
        && !name.is_empty()
    {
        return (name.clone(), target_type.clone());
    }
    let mut landing_user_fallback: Option<(String, String)> = None;
    if let Some(landing) = video_model.get("landing").and_then(Value::as_object) {
        let parsed_landing = parse_xhamster_target_from_url(&first_truthy_string(
            landing,
            &["link", "pageURL", "url"],
        ));
        if let Some((target_type, slug)) = parsed_landing {
            if matches!(target_type.as_str(), "creator" | "pornstar" | "channel") {
                return (slug, target_type);
            }
            landing_user_fallback = Some((slug, target_type));
        }
    }
    if let Some(channel_model) = video_model.get("channelModel").and_then(Value::as_object)
        && let Some((target_type, slug)) = parse_xhamster_target_from_url(&first_truthy_string(
            channel_model,
            &["channelURL", "pageURL", "url"],
        ))
    {
        return (slug, target_type);
    }
    if let Some(fallback) = landing_user_fallback {
        return fallback;
    }
    for key in ["creator", "pornstar", "author"] {
        if let Some(node) = video_model.get(key).and_then(Value::as_object) {
            if let Some((target_type, slug)) =
                parse_xhamster_target_from_url(&first_truthy_string(node, &["pageURL", "url"]))
            {
                return (slug, target_type);
            }
            let name = simple_string(node, "name");
            if !name.is_empty() {
                return (name, "creator".to_owned());
            }
        }
    }
    if let Some(channels) = video_model.get("channels").and_then(Value::as_array)
        && let Some(first) = channels.first().and_then(Value::as_object)
        && let Some((target_type, slug)) =
            parse_xhamster_target_from_url(&first_truthy_string(first, &["pageURL"]))
    {
        return (slug, target_type);
    }
    (String::new(), "creator".to_owned())
}

fn pick_uploader_node(node: Option<&Map<String, Value>>) -> (String, String) {
    let Some(node) = node else {
        return (String::new(), String::new());
    };
    let mut name = String::new();
    for key in ["name", "channelName", "displayName", "title"] {
        let value = crate::parsers::pornhub::video::truthy_value_string(node.get(key));
        let value = value.trim();
        if !value.is_empty() {
            name = html_escape::decode_html_entities(value).into_owned();
            break;
        }
    }
    let mut avatar = String::new();
    for key in [
        "logo",
        "siteLogoURL",
        "imageUserAvatarUrl",
        "avatarURL",
        "avatarUrl",
        "avatarThumbUrl",
        "avatar",
        "thumbURL",
        "thumbUrl",
        "logoThumbUrl",
        "imageURL",
        "imageUrl",
        "image",
    ] {
        let candidate = normalize_thumb_url(node.get(key));
        if !candidate.is_empty() {
            avatar = candidate;
            break;
        }
    }
    (name, avatar)
}

pub fn extract_xhamster_uploader_profile(video_model: &Map<String, Value>) -> (String, String) {
    let mut best_name = String::new();
    let mut best_avatar = String::new();
    let merge = |node: Option<&Map<String, Value>>,
                 best_name: &mut String,
                 best_avatar: &mut String|
     -> bool {
        let (name, avatar) = pick_uploader_node(node);
        if !name.is_empty() && best_name.is_empty() {
            *best_name = name;
        }
        if !avatar.is_empty() && best_avatar.is_empty() {
            *best_avatar = avatar;
        }
        !best_name.is_empty() && !best_avatar.is_empty()
    };
    let mut landing_user_meta = (String::new(), String::new());
    if let Some(landing) = video_model.get("landing").and_then(Value::as_object) {
        let parsed_landing = parse_xhamster_target_from_url(&first_truthy_string(
            landing,
            &["link", "pageURL", "url"],
        ));
        let (name, avatar) = pick_uploader_node(Some(landing));
        if parsed_landing
            .as_ref()
            .is_some_and(|(kind, _)| matches!(kind.as_str(), "creator" | "pornstar" | "channel"))
        {
            best_name = name;
            best_avatar = avatar;
            if !best_name.is_empty() && !best_avatar.is_empty() {
                return (best_name, best_avatar);
            }
        } else {
            landing_user_meta = (name, avatar);
        }
    }
    if merge(
        video_model.get("channelModel").and_then(Value::as_object),
        &mut best_name,
        &mut best_avatar,
    ) {
        return (best_name, best_avatar);
    }
    if !landing_user_meta.0.is_empty() && best_name.is_empty() {
        best_name = landing_user_meta.0;
    }
    if !landing_user_meta.1.is_empty() && best_avatar.is_empty() {
        best_avatar = landing_user_meta.1;
    }
    if !best_name.is_empty() && !best_avatar.is_empty() {
        return (best_name, best_avatar);
    }
    for key in ["creator", "pornstar", "author"] {
        if merge(
            video_model.get(key).and_then(Value::as_object),
            &mut best_name,
            &mut best_avatar,
        ) {
            return (best_name, best_avatar);
        }
    }
    if let Some(first) = video_model
        .get("channels")
        .and_then(Value::as_array)
        .and_then(|channels| channels.first())
        .and_then(Value::as_object)
    {
        merge(Some(first), &mut best_name, &mut best_avatar);
    }
    (best_name, best_avatar)
}

fn opt_height_in_quality_map(option: &Map<String, Value>) -> i64 {
    let quality = crate::parsers::pornhub::video::truthy_value_string(option.get("quality"));
    let bytes = quality.as_bytes();
    for start in 0..bytes.len() {
        if !bytes[start].is_ascii_digit() {
            continue;
        }
        let mut end = start;
        while end < bytes.len() && bytes[end].is_ascii_digit() && end - start < 4 {
            end += 1;
        }
        return quality[start..end].parse::<i64>().unwrap_or(0);
    }
    0
}

fn url_host_lowercase(raw_url: &str) -> Option<String> {
    url::Url::parse(raw_url)
        .ok()
        .and_then(|parsed| parsed.host_str().map(str::to_ascii_lowercase))
}

async fn probe_hls_media_playlist(
    ctx: &TaskHttpContext,
    variant_url: &str,
    referer: &str,
    timeout: f64,
    vkey: &str,
    quality: &str,
) -> Result<bool, ()> {
    let options = FetchOptions::get()
        .headers(xh_headers(referer))
        .timeout_secs(timeout)
        .max_retries(1)
        .log_label(format!("xHamster HLS 线路校验 {vkey} ({quality})"));
    match ctx.fetch_with_pow(variant_url, options).await {
        Ok(response) => {
            if response.status_code >= 400 {
                return Ok(false);
            }
            let effective_url = if response.final_url.is_empty() {
                variant_url
            } else {
                response.final_url.as_str()
            };
            Ok(classify_hls_media_playlist(&response.text, effective_url)
                == HlsMediaPlaylistClass::Complete)
        }
        Err(err) if err.is_cancelled() => Err(()),
        Err(_) => Ok(false),
    }
}

async fn fetch_xh_page_html(
    ctx: &TaskHttpContext,
    page_url: &str,
    vkey: &str,
    timeout: f64,
) -> Result<crate::parsers::client::PowFetchResult, crate::parsers::client::TaskHttpError> {
    let options = FetchOptions::get()
        .headers(xh_headers(""))
        .timeout_secs(timeout.max(5.0))
        .log_label(format!(
            "xHamster 详情页 {}",
            if vkey.is_empty() { page_url } else { vkey }
        ));
    ctx.fetch_with_pow(page_url, options).await
}

pub async fn fetch_xhamster_video_detail(
    ctx: &TaskHttpContext,
    page_url: &str,
    options: &DetailFetchOptions,
) -> VideoDetail {
    let mut vkey = extract_xhamster_viewkey(Some(page_url)).unwrap_or_default();
    let req_timeout = options.timeout.unwrap_or(15.0).max(5.0);

    let response = match fetch_xh_page_html(ctx, page_url, &vkey, req_timeout).await {
        Ok(response) => response,
        Err(err) => {
            return VideoDetail {
                viewkey: vkey.clone(),
                title: format!("解析失败_{vkey}"),
                page_url: page_url.to_owned(),
                referer_url: page_url.to_owned(),
                page_num: options.page_num,
                item_num: options.item_num,
                error: Some(if err.message().is_empty() {
                    "页面获取失败".to_owned()
                } else {
                    err.message()
                }),
                ..VideoDetail::default()
            };
        }
    };
    if response.status_code == 404 {
        return VideoDetail {
            viewkey: vkey.clone(),
            title: format!("解析失败_{vkey}"),
            page_url: page_url.to_owned(),
            referer_url: response.final_url,
            page_num: options.page_num,
            item_num: options.item_num,
            error: Some("404 无效/已删除视频".to_owned()),
            ..VideoDetail::default()
        };
    }
    if response.status_code == 423 {
        return VideoDetail {
            viewkey: vkey.clone(),
            title: if vkey.is_empty() {
                "仅上传者可见视频".to_owned()
            } else {
                format!("仅上传者可见_{vkey}")
            },
            page_url: page_url.to_owned(),
            referer_url: response.final_url,
            page_num: options.page_num,
            item_num: options.item_num,
            error: Some("仅上传者可见 (HTTP 423)".to_owned()),
            filtered_out: true,
            ..VideoDetail::default()
        };
    }
    if response.status_code >= 400 {
        return VideoDetail {
            viewkey: vkey.clone(),
            title: format!("解析失败_{vkey}"),
            page_url: page_url.to_owned(),
            referer_url: response.final_url,
            page_num: options.page_num,
            item_num: options.item_num,
            error: Some(format!("详情页返回 HTTP {}", response.status_code)),
            ..VideoDetail::default()
        };
    }
    let final_url = if response.final_url.is_empty() {
        page_url.to_owned()
    } else {
        response.final_url.clone()
    };
    let Some(initials) = extract_xhamster_initials(&response.text) else {
        return VideoDetail {
            viewkey: vkey.clone(),
            title: format!("解析失败_{vkey}"),
            page_url: page_url.to_owned(),
            referer_url: final_url,
            page_num: options.page_num,
            item_num: options.item_num,
            error: Some("未在页面中找到 xHamster 播放数据".to_owned()),
            ..VideoDetail::default()
        };
    };
    let mut effective_qualities = options.preferred_qualities.clone();

    let video_model = initials
        .get("videoModel")
        .and_then(Value::as_object)
        .cloned()
        .unwrap_or_default();
    let layout_page = initials
        .get("layoutPage")
        .and_then(Value::as_object)
        .cloned()
        .unwrap_or_default();
    let moment_props = layout_page
        .get("momentProps")
        .and_then(Value::as_object)
        .cloned()
        .unwrap_or_default();
    let meta_model: &Map<String, Value> = if video_model.is_empty() {
        &moment_props
    } else {
        &video_model
    };

    let xplayer2 = initials.get("xplayerSettings2").and_then(Value::as_object);
    let xplayer: Map<String, Value> = if let Some(xplayer2) = xplayer2 {
        if xplayer2.get("sources").is_some_and(Value::is_object) {
            xplayer2.clone()
        } else {
            initials
                .get("xplayerSettings")
                .and_then(Value::as_object)
                .cloned()
                .unwrap_or_default()
        }
    } else {
        initials
            .get("xplayerSettings")
            .and_then(Value::as_object)
            .cloned()
            .unwrap_or_default()
    };

    if vkey.is_empty() {
        vkey = simple_string(meta_model, "idHashSlug");
        if vkey.is_empty()
            && let Some(page) = meta_model.get("pageURL").and_then(Value::as_str)
        {
            vkey = extract_xhamster_viewkey(Some(page)).unwrap_or_default();
        }
        if vkey.is_empty() {
            vkey = extract_xhamster_viewkey(Some(&final_url)).unwrap_or_default();
        }
        if vkey.is_empty()
            && let Some(id) = meta_model.get("id")
            && crate::parsers::pornhub::video::value_is_truthy(Some(id))
        {
            vkey = format!(
                "xh_{}",
                crate::parsers::pornhub::video::truthy_value_string(Some(id))
            );
        }
    }

    let raw_title = simple_string(meta_model, "title");
    let title = if !raw_title.is_empty() {
        html_escape::decode_html_entities(&raw_title).into_owned()
    } else {
        let fallback = if vkey.is_empty() {
            basename(&final_url)
        } else {
            vkey.clone()
        };
        format!("未知标题_{fallback}")
    };
    let published_at = timestamp_to_ymd(meta_model.get("created"));
    let raw_dur = meta_model
        .get("duration")
        .filter(|value| !value.is_null())
        .or_else(|| xplayer.get("duration"));
    let duration_seconds = match raw_dur {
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
    let (uploader_name, uploader_type) =
        extract_xhamster_uploader(meta_model, options.uploader_hint.as_ref());
    let (uploader_display_name, uploader_avatar_url) =
        extract_xhamster_uploader_profile(meta_model);
    let subscribe_action =
        crate::parsers::xhamster::subscriptions::extract_xhamster_subscribe_action(Some(&initials));

    if let Some(reason) = matches_keywords(
        &title,
        options.include_keywords.as_ref(),
        options.exclude_keywords.as_ref(),
    ) {
        return VideoDetail {
            viewkey: vkey,
            title,
            page_url: page_url.to_owned(),
            referer_url: final_url,
            uploader_username: uploader_name,
            uploader_type,
            uploader_display_name,
            uploader_avatar_url,
            page_num: options.page_num,
            item_num: options.item_num,
            error: Some(reason),
            filtered_out: true,
            published_at,
            duration_seconds,
            subscribe_action,
            ..VideoDetail::default()
        };
    }

    let mut raw_sources: Map<String, Value> = xplayer
        .get("sources")
        .and_then(Value::as_object)
        .cloned()
        .unwrap_or_default();
    let mut sources_from_moment = false;
    if !has_any_raw_source_url(&Value::Object(raw_sources.clone()))
        && let Some(moment_sources) = moment_props.get("sources").and_then(Value::as_object)
    {
        raw_sources = moment_sources.clone();
        sources_from_moment = true;
    }
    let raw_rev = initials.get("xplayerRev").cloned().unwrap_or(Value::Null);
    let had_raw_sources = has_any_raw_source_url(&Value::Object(raw_sources.clone()));
    let pref_codec = if options
        .xh_preferred_codec
        .trim()
        .eq_ignore_ascii_case("av1")
    {
        "av1"
    } else {
        "h264"
    };

    let active_cfg = active_xh_v2_config();
    let mut rev_map = decode_xhamster_rev(&raw_rev, Some(&active_cfg));
    let mut decoded_sources = if raw_sources.is_empty() {
        Value::Object(Map::new())
    } else {
        decode_xhamster_sources(
            &Value::Object(raw_sources.clone()),
            Some(&rev_map),
            Some(&active_cfg),
        )
    };
    let mut mp4_options = {
        let map = decoded_sources.as_object().cloned().unwrap_or_default();
        extract_standard_mp4_options(&map)
    };
    let mut hls_candidates = {
        let map = decoded_sources.as_object().cloned().unwrap_or_default();
        extract_hls_master_candidates(&map, pref_codec)
    };

    if had_raw_sources
        && hls_candidates.is_empty()
        && mp4_options.is_empty()
        && let Some(refreshed_cfg) =
            refresh_xhamster_v2_config_from_html(ctx, &response.text, &final_url, req_timeout).await
        && refreshed_cfg != active_cfg
    {
        rev_map = decode_xhamster_rev(&raw_rev, Some(&refreshed_cfg));
        decoded_sources = decode_xhamster_sources(
            &Value::Object(raw_sources.clone()),
            Some(&rev_map),
            Some(&refreshed_cfg),
        );
        let map = decoded_sources.as_object().cloned().unwrap_or_default();
        mp4_options = extract_standard_mp4_options(&map);
        hls_candidates = extract_hls_master_candidates(&map, pref_codec);
    }

    if hls_candidates.is_empty()
        && mp4_options.is_empty()
        && !sources_from_moment
        && moment_props.get("sources").is_some_and(Value::is_object)
    {
        let fallback_sources = decode_xhamster_sources(
            moment_props.get("sources").unwrap_or(&Value::Null),
            Some(&rev_map),
            Some(&active_xh_v2_config()),
        );
        let map = fallback_sources.as_object().cloned().unwrap_or_default();
        mp4_options = extract_standard_mp4_options(&map);
        hls_candidates = extract_hls_master_candidates(&map, pref_codec);
    }

    let mp4_sources: Vec<MediaSource> = if options.include_mp4_sources && !mp4_options.is_empty() {
        let mut sorted: Vec<&Map<String, Value>> = mp4_options.iter().collect();
        sorted.sort_by_key(|option| std::cmp::Reverse(opt_height_in_quality_map(option)));
        sorted
            .into_iter()
            .map(|option| {
                let url = option
                    .get("videoUrl")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_owned();
                let quality =
                    crate::parsers::pornhub::video::truthy_value_string(option.get("quality"));
                MediaSource::new(url, quality)
            })
            .collect()
    } else {
        Vec::new()
    };

    let decode_failed = had_raw_sources && hls_candidates.is_empty() && mp4_options.is_empty();

    let validate_variant =
        !options.excluded_hls_hosts.is_empty() || !options.excluded_hls_urls.is_empty();
    if !options.excluded_hls_hosts.is_empty() {
        let mut preferred = Vec::with_capacity(hls_candidates.len());
        let mut deprioritized = Vec::new();
        for candidate in hls_candidates {
            let excluded = url_host_lowercase(&candidate.1)
                .is_some_and(|host| options.excluded_hls_hosts.contains(&host));
            if excluded {
                deprioritized.push(candidate);
            } else {
                preferred.push(candidate);
            }
        }
        preferred.extend(deprioritized);
        hls_candidates = preferred;
    }

    let mut selected_variant: Option<HlsVariant> = None;
    let mut selected_master_url = String::new();
    let mut fallback_muxed: Option<(HlsVariant, String)> = None;
    let mut fallback_separate: Option<(HlsVariant, String)> = None;
    let mut had_any_variants = false;
    let mut hls_sources: Vec<MediaSource> = Vec::new();

    for (codec, master_url) in &hls_candidates {
        if options.excluded_hls_urls.contains(master_url) {
            continue;
        }
        if ctx.is_cancelled() {
            return VideoDetail {
                viewkey: vkey,
                title,
                page_url: page_url.to_owned(),
                referer_url: final_url,
                page_num: options.page_num,
                item_num: options.item_num,
                error: Some("操作已取消".to_owned()),
                ..VideoDetail::default()
            };
        }
        let master_options = FetchOptions::get()
            .headers(xh_headers(&final_url))
            .timeout_secs(req_timeout)
            .max_retries(2)
            .log_label(format!("xHamster HLS 清单 {vkey} ({codec})"));
        let master_res = match ctx.fetch_with_pow(master_url, master_options).await {
            Ok(response) => response,
            Err(err) if err.is_cancelled() => {
                return VideoDetail {
                    viewkey: vkey,
                    title,
                    page_url: page_url.to_owned(),
                    referer_url: final_url,
                    page_num: options.page_num,
                    item_num: options.item_num,
                    error: Some("操作已取消".to_owned()),
                    ..VideoDetail::default()
                };
            }
            Err(_) => continue,
        };
        if master_res.status_code >= 400 || !master_res.text.contains("#EXTM3U") {
            continue;
        }
        let effective_master_url = if master_res.final_url.is_empty() {
            master_url.clone()
        } else {
            master_res.final_url.clone()
        };
        let variants = parse_hls_master_variants(&master_res.text, &effective_master_url);
        if variants.is_empty() {
            continue;
        }
        had_any_variants = true;
        if options.include_mp4_sources && hls_sources.is_empty() {
            let mut seen_labels: HashSet<String> = HashSet::new();
            for variant in &variants {
                let q_label = if !variant.quality.is_empty() {
                    variant.quality.clone()
                } else if variant.height > 0 {
                    format!("{}p", variant.height)
                } else {
                    "auto".to_owned()
                };
                if seen_labels.insert(q_label.clone()) {
                    hls_sources.push(MediaSource::with_audio(
                        variant.url.clone(),
                        q_label,
                        variant.audio_url.clone(),
                        variant.bandwidth,
                    ));
                }
            }
        }
        let mut usable: Vec<HlsVariant> = if let Some(effective) = effective_qualities.as_ref() {
            if !effective.is_empty() {
                let filtered: Vec<HlsVariant> = variants
                    .iter()
                    .filter(|variant| effective.contains(&variant.height.to_string()))
                    .cloned()
                    .collect();
                if filtered.is_empty() {
                    continue;
                }
                filtered
            } else {
                variants
            }
        } else {
            variants
        };
        if !options.excluded_hls_urls.is_empty() {
            usable.retain(|variant| !options.excluded_hls_urls.contains(&variant.url));
            if usable.is_empty() {
                continue;
            }
        }
        let candidate = usable[0].clone();
        if options.include_mp4_sources || !candidate.has_separate_audio() {
            if validate_variant {
                match probe_hls_media_playlist(
                    ctx,
                    &candidate.url,
                    &final_url,
                    req_timeout,
                    &vkey,
                    &candidate.quality,
                )
                .await
                {
                    Ok(true) => {
                        selected_variant = Some(candidate);
                        selected_master_url = effective_master_url;
                        break;
                    }
                    Ok(false) => {
                        for alt in usable.iter().skip(1) {
                            if !options.include_mp4_sources && alt.has_separate_audio() {
                                continue;
                            }
                            if fallback_muxed
                                .as_ref()
                                .is_some_and(|(current, _)| alt.height <= current.height)
                            {
                                break;
                            }
                            match probe_hls_media_playlist(
                                ctx,
                                &alt.url,
                                &final_url,
                                req_timeout,
                                &vkey,
                                &alt.quality,
                            )
                            .await
                            {
                                Ok(true) => {
                                    fallback_muxed =
                                        Some((alt.clone(), effective_master_url.clone()));
                                    break;
                                }
                                Ok(false) => continue,
                                Err(()) => {
                                    return VideoDetail {
                                        viewkey: vkey,
                                        title,
                                        page_url: page_url.to_owned(),
                                        referer_url: final_url,
                                        page_num: options.page_num,
                                        item_num: options.item_num,
                                        error: Some("操作已取消".to_owned()),
                                        ..VideoDetail::default()
                                    };
                                }
                            }
                        }
                        continue;
                    }
                    Err(()) => {
                        return VideoDetail {
                            viewkey: vkey,
                            title,
                            page_url: page_url.to_owned(),
                            referer_url: final_url,
                            page_num: options.page_num,
                            item_num: options.item_num,
                            error: Some("操作已取消".to_owned()),
                            ..VideoDetail::default()
                        };
                    }
                }
            }
            selected_variant = Some(candidate);
            selected_master_url = effective_master_url;
            break;
        }
        let height = candidate.height;
        let same_muxed = usable
            .iter()
            .find(|variant| variant.height == height && !variant.has_separate_audio())
            .cloned();
        if let Some(same_muxed) = same_muxed {
            let valid = if validate_variant {
                match probe_hls_media_playlist(
                    ctx,
                    &same_muxed.url,
                    &final_url,
                    req_timeout,
                    &vkey,
                    &same_muxed.quality,
                )
                .await
                {
                    Ok(ok) => ok,
                    Err(()) => {
                        return VideoDetail {
                            viewkey: vkey,
                            title,
                            page_url: page_url.to_owned(),
                            referer_url: final_url,
                            page_num: options.page_num,
                            item_num: options.item_num,
                            error: Some("操作已取消".to_owned()),
                            ..VideoDetail::default()
                        };
                    }
                }
            } else {
                true
            };
            if valid {
                selected_variant = Some(same_muxed);
                selected_master_url = effective_master_url;
                break;
            }
        }
        if height > 0 {
            let height_set = BTreeSet::from([height.to_string()]);
            let (direct, _, _) = select_best_mp4_option(&mp4_options, Some(&height_set));
            if direct.is_some() {
                selected_variant = None;
                fallback_muxed = None;
                fallback_separate = None;
                effective_qualities = Some(height_set);
                break;
            }
        }
        let lower_muxed = usable
            .iter()
            .find(|variant| !variant.has_separate_audio())
            .cloned();
        if let Some(lower_muxed) = lower_muxed
            && fallback_muxed
                .as_ref()
                .is_none_or(|(current, _)| lower_muxed.height > current.height)
        {
            let valid = if validate_variant {
                match probe_hls_media_playlist(
                    ctx,
                    &lower_muxed.url,
                    &final_url,
                    req_timeout,
                    &vkey,
                    &lower_muxed.quality,
                )
                .await
                {
                    Ok(ok) => ok,
                    Err(()) => {
                        return VideoDetail {
                            viewkey: vkey,
                            title,
                            page_url: page_url.to_owned(),
                            referer_url: final_url,
                            page_num: options.page_num,
                            item_num: options.item_num,
                            error: Some("操作已取消".to_owned()),
                            ..VideoDetail::default()
                        };
                    }
                }
            } else {
                true
            };
            if valid {
                fallback_muxed = Some((lower_muxed, effective_master_url.clone()));
            }
        }
        if fallback_separate.is_none() {
            fallback_separate = Some((candidate, effective_master_url.clone()));
        }
    }

    if selected_variant.is_none() && (fallback_muxed.is_some() || fallback_separate.is_some()) {
        let (mp4_url, mp4_quality, mp4_err) = if mp4_options.is_empty() {
            (None, None, None)
        } else {
            select_best_mp4_option(&mp4_options, effective_qualities.as_ref())
        };
        let mp4_ok = mp4_url.is_some() && mp4_err.is_none();
        let mp4_height = if mp4_ok {
            let quality_text = mp4_quality.clone().unwrap_or_default();
            let digits: String = quality_text
                .chars()
                .filter(|ch| ch.is_ascii_digit())
                .collect();
            digits.parse::<i64>().unwrap_or(0)
        } else {
            0
        };
        if let Some((variant, master)) = fallback_muxed.clone() {
            if !(mp4_ok && mp4_height > variant.height) {
                selected_variant = Some(variant);
                selected_master_url = master;
            }
        } else if !mp4_ok && let Some((variant, master)) = fallback_separate.clone() {
            selected_variant = Some(variant);
            selected_master_url = master;
        }
    }

    if let Some(variant) = selected_variant {
        if options.download_context && variant.has_separate_audio() {
            return VideoDetail {
                viewkey: vkey,
                title,
                page_url: page_url.to_owned(),
                referer_url: final_url,
                quality: variant.quality,
                video_format: "hls".to_owned(),
                uploader_username: uploader_name,
                uploader_type,
                uploader_display_name,
                uploader_avatar_url,
                page_num: options.page_num,
                item_num: options.item_num,
                error: Some(XH_SEPARATE_AUDIO_DOWNLOAD_UNSUPPORTED.to_owned()),
                filtered_out: true,
                download_unsupported: true,
                mp4_sources,
                hls_sources,
                published_at,
                duration_seconds,
                subscribe_action,
                ..VideoDetail::default()
            };
        }
        let download_url = if variant.has_separate_audio() {
            selected_master_url
        } else {
            variant.url.clone()
        };
        return VideoDetail {
            viewkey: vkey,
            title,
            page_url: page_url.to_owned(),
            referer_url: final_url,
            download_url: Some(download_url),
            quality: variant.quality,
            video_format: "hls".to_owned(),
            uploader_username: uploader_name,
            uploader_type,
            uploader_display_name,
            uploader_avatar_url,
            page_num: options.page_num,
            item_num: options.item_num,
            mp4_sources,
            hls_sources,
            published_at,
            duration_seconds,
            subscribe_action,
            ..VideoDetail::default()
        };
    }

    let mut sel_err: Option<String> = None;
    if !mp4_options.is_empty() {
        let (dl_url, quality, error) =
            select_best_mp4_option(&mp4_options, effective_qualities.as_ref());
        if let (Some(dl_url), None) = (dl_url, &error) {
            return VideoDetail {
                viewkey: vkey,
                title,
                page_url: page_url.to_owned(),
                referer_url: final_url,
                download_url: Some(dl_url),
                quality: quality.unwrap_or_default(),
                video_format: "mp4".to_owned(),
                uploader_username: uploader_name,
                uploader_type,
                uploader_display_name,
                uploader_avatar_url,
                page_num: options.page_num,
                item_num: options.item_num,
                mp4_sources,
                hls_sources,
                published_at,
                duration_seconds,
                subscribe_action,
                ..VideoDetail::default()
            };
        }
        sel_err = error;
    }
    let filtered_out = effective_qualities
        .as_ref()
        .is_some_and(|qualities| !qualities.is_empty())
        && (had_any_variants || !mp4_options.is_empty());
    if filtered_out && sel_err.is_none() {
        let mut sorted: Vec<&String> = effective_qualities
            .as_ref()
            .map(|qualities| qualities.iter().collect())
            .unwrap_or_default();
        sorted.sort_by(|a, b| {
            let ah = a.parse::<i64>().unwrap_or(0);
            let bh = b.parse::<i64>().unwrap_or(0);
            bh.cmp(&ah)
        });
        let q_str = sorted
            .iter()
            .map(|s| s.as_str())
            .collect::<Vec<_>>()
            .join(",");
        sel_err = Some(format!("无偏好画质 ({q_str}p)"));
    }
    if sel_err.is_none() {
        sel_err = Some(if decode_failed {
            "xHamster 播放地址解密失败（站点加密方式可能已更新）".to_owned()
        } else {
            "无可用 HLS/MP4 媒体源".to_owned()
        });
    }
    VideoDetail {
        viewkey: vkey,
        title,
        page_url: page_url.to_owned(),
        referer_url: final_url,
        uploader_username: uploader_name,
        uploader_type,
        uploader_display_name,
        uploader_avatar_url,
        page_num: options.page_num,
        item_num: options.item_num,
        error: sel_err,
        filtered_out,
        mp4_sources,
        hls_sources,
        published_at,
        duration_seconds,
        subscribe_action,
        ..VideoDetail::default()
    }
}
