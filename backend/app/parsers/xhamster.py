"""xHamster parser: URL detection, 7-PRNG media decryption, list/favorites/subscription scanning, and video details."""

from __future__ import annotations

import asyncio
import base64
import html as html_lib
import json
import os
import random
import re
import sys
import time
import urllib.parse
import weakref
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Awaitable, Callable, Dict, Iterator, List, Optional, Set, Tuple

from ..cancel import StopRequested, until_stopped
from ..services.filename import normalize_published_date
from .http_session import PowFetchResult, TaskHttpContext, parse_cookie_string
from .target import SubscribeAction, SubscribeResult, SubscriptionFetchError, SubscriptionList
from .urls import is_media_url, is_site_url, is_xhamster_host

XH_ORIGIN = "https://xhamster.com"
_XH_HEX_RE = re.compile(r"^[0-9a-fA-F]+$")
_XH_PRINTABLE_RE = re.compile(r"^[\x20-\x7E]+$")
_XH_SUBDOMAIN_LABEL_RE = re.compile(r"^[a-zA-Z0-9-]+$")
_XH_XPLAYER_SCRIPT_RE = re.compile(
    r'<script\b[^>]*\bsrc=["\']([^"\']*xplayer[^"\']*\.js(?:\?[^"\']*)?)["\']',
    re.IGNORECASE,
)
_XH_QUOTED_B64_RE = re.compile(r'["\']([A-Za-z0-9+/=_-]{100,400})["\']')
_XH_RAW_CFG_JSON_RE = re.compile(r'\{[^{}]*"table"\s*:\s*"[^"]{64}"[^{}]*\}')
_XH_USER_SHORTS_NAV_RE = re.compile(
    r'<a\b[^>]*\bhref=["\']([^"\']*/users/[^"\'/]+/shorts)["\'][^>]*>(.*?)</a>',
    re.IGNORECASE | re.DOTALL,
)
_XH_NAV_COUNT_RE = re.compile(
    r'<span\b[^>]*\bclass=["\'][^"\']*\bvalue\b[^"\']*["\'][^>]*>\s*([^<]+?)\s*</span>',
    re.IGNORECASE,
)
_JS_OBF_B64_LOOKUP = {
    ch: idx for idx, ch in enumerate("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789+/=")
}
_XH_INITIALS_RE = re.compile(r"window\.initials\s*=\s*\{")
_XH_RESOLUTION_RE = re.compile(r"RESOLUTION\s*=\s*(\d+)\s*x\s*(\d+)", re.IGNORECASE)
_XH_BANDWIDTH_RE = re.compile(r"(?:AVERAGE-)?BANDWIDTH\s*=\s*(\d+)", re.IGNORECASE)
_XH_CODECS_RE = re.compile(r'CODECS\s*=\s*"([^"]+)"', re.IGNORECASE)
_XH_QUALITY_IN_URI_RE = re.compile(r"(?:^|[/_.-])(\d{3,4})p(?=[._/-]|$)", re.IGNORECASE)
_HLS_ATTRIBUTE_RE = re.compile(r'(?:^|,)\s*([A-Z0-9-]+)\s*=\s*(?:"([^"]*)"|([^,]*))')
_OFFLOAD_HTML_THRESHOLD = 32_768


def is_xhamster_url(url: Optional[str]) -> bool:
    return is_site_url((url or "").strip(), "xhamster", legacy_http=True)


def detect_site_from_url(url: Optional[str]) -> str:
    return "xhamster" if is_xhamster_url(url) else "pornhub"


def extract_xhamster_viewkey(url: Optional[str]) -> Optional[str]:
    """Extract canonical xHamster video identifier (e.g. ``xhOwQIZ`` or legacy ``xh_12345678``)."""
    raw = (url or "").strip()
    if not raw:
        return None
    if not is_xhamster_url(raw):
        return None
    try:
        parsed = urllib.parse.urlparse(raw)
    except ValueError:
        return None
    parts = [p for p in parsed.path.strip("/").split("/") if p]
    if len(parts) < 2:
        return None
    head = parts[0].lower()
    if head in {"videos", "movies", "shorts"}:
        slug = parts[1].strip()
        if legacy := re.fullmatch(r"video-([0-9]+)", slug):
            return f"xh_{legacy.group(1)}"
        m_hash = re.search(r"(?:^|-)(xh[A-Za-z0-9]{4,})$", slug)
        if m_hash:
            return m_hash.group(1)
        m_num = re.search(r"(?:^|-)(\d{4,})$", slug)
        if m_num:
            return f"xh_{m_num.group(1)}"
        return None
    if head == "embed":
        slug = parts[1].strip()
        if re.fullmatch(r"xh[A-Za-z0-9]{4,}", slug):
            return slug
        if re.fullmatch(r"\d{4,}", slug):
            return f"xh_{slug}"
    return None


def build_xhamster_video_page_url(viewkey: str) -> str:
    legacy = re.fullmatch(r"xh_([0-9]+)", viewkey)
    slug = f"video-{legacy.group(1)}" if legacy else urllib.parse.quote(viewkey, safe="")
    return f"{XH_ORIGIN}/videos/{slug}"


def build_xhamster_short_page_url(viewkey: str) -> str:
    if re.fullmatch(r"xh_([0-9]+)", viewkey or ""):
        return build_xhamster_video_page_url(viewkey)
    slug = urllib.parse.quote((viewkey or "").strip(), safe="")
    return f"{XH_ORIGIN}/shorts/{slug}"


def is_xhamster_short_url(url: Optional[str]) -> bool:
    """Return True for a single xHamster Short video page URL (``/shorts/<slug>``)."""
    raw = (url or "").strip()
    if not raw or not is_xhamster_url(raw):
        return False
    try:
        parts = [p for p in urllib.parse.urlparse(raw).path.strip("/").split("/") if p]
    except ValueError:
        return False
    return len(parts) >= 2 and parts[0].lower() == "shorts" and extract_xhamster_viewkey(raw) is not None


def is_xhamster_shorts_list_url(url: Optional[str]) -> bool:
    """Return True for an xHamster creator/pornstar/channel/user ``/shorts`` listing URL."""
    raw = (url or "").strip()
    if not raw or not is_xhamster_url(raw):
        return False
    try:
        parts = [p for p in urllib.parse.urlparse(raw).path.strip("/").split("/") if p]
    except ValueError:
        return False
    if len(parts) < 3:
        return False
    head = parts[0].lower()
    if head not in {"creators", "pornstars", "channels", "users"}:
        return False
    if head == "users" and len(parts) >= 4 and parts[1].lower() == "profiles":
        return parts[3].lower() == "shorts"
    return parts[2].lower() == "shorts"


def is_xhamster_video_url(url: Optional[str]) -> bool:
    return extract_xhamster_viewkey(url) is not None


def _xh_headers(referer: str = "") -> Dict[str, str]:
    return {
        "Referer": referer or f"{XH_ORIGIN}/",
        "Accept-Language": "en-US,en;q=0.9",
    }


# ---------------------------------------------------------------------------
# 7-PRNG Hex URL Decryption (exact port of xplayer-no-ads.js `oY` & `oV`)
# ---------------------------------------------------------------------------
def _prng_bytes(algo: int, seed: int) -> Iterator[int]:
    i = seed & 0xFFFFFFFF
    if algo == 1:
        while True:
            i = ((i * 1664525) + 0x3C6EF35F) & 0xFFFFFFFF
            yield i & 0xFF
    elif algo == 2:
        while True:
            i ^= (i << 13) & 0xFFFFFFFF
            i ^= i >> 17
            i ^= (i << 5) & 0xFFFFFFFF
            yield i & 0xFF
    elif algo == 3:
        while True:
            i = (i + 0x9E3779B9) & 0xFFFFFFFF
            e = i
            e ^= e >> 16
            e = (e * 0x85EBCA77) & 0xFFFFFFFF
            e ^= e >> 13
            e = (e * 0xC2B2AE3D) & 0xFFFFFFFF
            e ^= e >> 16
            yield e & 0xFF
    elif algo == 4:
        while True:
            i = (i + 0x6D2B79F5) & 0xFFFFFFFF
            e = ((i << 7) | (i >> 25)) & 0xFFFFFFFF
            e = (e + 0x9E3779B9) & 0xFFFFFFFF
            e ^= e >> 11
            e = (e * 0x27D4EB2D) & 0xFFFFFFFF
            yield e & 0xFF
    elif algo == 5:
        while True:
            i ^= (i << 7) & 0xFFFFFFFF
            i ^= i >> 9
            i ^= (i << 8) & 0xFFFFFFFF
            i = (i + 0xA5A5A5A5) & 0xFFFFFFFF
            yield i & 0xFF
    elif algo == 6:
        while True:
            i = ((i * 0x2C9277B5) + 0xAC564B05) & 0xFFFFFFFF
            yield ((i ^ (i >> 18)) >> ((i >> 27) & 31)) & 0xFF
    elif algo == 7:
        while True:
            i = (i + 0x9E3779B9) & 0xFFFFFFFF
            e = (i ^ ((i << 5) & 0xFFFFFFFF)) & 0xFFFFFFFF
            e = (e * 0x7FEB352D) & 0xFFFFFFFF
            e ^= e >> 15
            e = (e * 0x846CA68B) & 0xFFFFFFFF
            yield e & 0xFF
    else:
        raise ValueError(f"Unknown xHamster algoId: {algo}")


def decode_xhamster_hex(encoded: str) -> Optional[str]:
    """Decode a full hex-obfuscated xHamster string (legacy ``oY``). Returns ``None`` if not encoded."""
    if not isinstance(encoded, str):
        return None
    length = len(encoded)
    if length < 12 or (length & 1) != 0 or not _XH_HEX_RE.fullmatch(encoded):
        return None
    try:
        raw = bytes.fromhex(encoded)
    except ValueError:
        return None
    if len(raw) < 6:
        return None
    algo = raw[0]
    if algo not in (1, 2, 3, 4, 5, 6, 7):
        return None
    seed = raw[1] | (raw[2] << 8) | (raw[3] << 16) | (raw[4] << 24)
    gen = _prng_bytes(algo, seed)
    out = bytes((b ^ next(gen)) & 0xFF for b in raw[5:])
    try:
        decoded = out.decode("utf-8")
    except UnicodeDecodeError:
        decoded = out.decode("latin-1")
    if decoded and _XH_PRINTABLE_RE.fullmatch(decoded):
        return decoded
    return None


# ---------------------------------------------------------------------------
# v2 Custom-Base64 + 6-PRNG URL Decryption & xplayerRev Rewriting
# (exact port of xplayer.js modules 51991 & 17686)
# ---------------------------------------------------------------------------
@dataclass(frozen=True)
class XhCipherConfig:
    config_id: int
    key: int
    table: str
    order: Tuple[int, ...]
    lookup: Dict[str, int]


def _build_xh_v2_config(config_id: int, key: int, table: str, order: Tuple[int, ...]) -> XhCipherConfig:
    return XhCipherConfig(
        config_id=int(config_id),
        key=int(key) & 0xFFFFFFFF,
        table=table,
        order=tuple(int(x) for x in order),
        lookup={ch: idx for idx, ch in enumerate(table)},
    )


_DEFAULT_XH_V2_CONFIG = _build_xh_v2_config(
    config_id=1,
    key=1237489019,
    table="mK5kEwoGMevnTQcqLdYz-jt394J6xy_10hSIPAROBW8lCUrZiHVDp2gNufsbX7aF",
    order=(4, 5, 1, 0, 2, 3),
)
_ACTIVE_XH_V2_CONFIG: XhCipherConfig = _DEFAULT_XH_V2_CONFIG
_XH_SCRIPT_CONFIG_CACHE: Dict[str, Optional[XhCipherConfig]] = {}
_XH_SCRIPT_CACHE_MAX = 16
_XH_REFRESH_LOCKS: "weakref.WeakKeyDictionary[asyncio.AbstractEventLoop, asyncio.Lock]" = weakref.WeakKeyDictionary()


def _rotl32(value: int, shift: int) -> int:
    n = shift & 31
    v = value & 0xFFFFFFFF
    if n == 0:
        return v
    return (((v << n) & 0xFFFFFFFF) | (v >> (32 - n))) & 0xFFFFFFFF


def _prng_v2_step(algo: int, state: int) -> Tuple[int, int]:
    t = state & 0xFFFFFFFF
    if algo == 0:
        e = (t + 0x8164D35D) & 0xFFFFFFFF
        n = ((e ^ (e >> 15)) * 0x37C82373) & 0xFFFFFFFF
        o = ((n ^ (n >> 13)) * 0x0A4955D1) & 0xFFFFFFFF
        return e, (o ^ (o >> 16)) & 0xFF
    if algo == 1:
        e = (((t * 0xC2569A5D) & 0xFFFFFFFF) + 0x0299B133) & 0xFFFFFFFF
        return e, ((e ^ (e >> 17)) >> (((e >> 28) + 8) & 31)) & 0xFF
    if algo == 2:
        e = (t + 0x697D0BB7) & 0xFFFFFFFF
        n = (e ^ ((e << 7) & 0xFFFFFFFF)) & 0xFFFFFFFF
        m = ((n ^ (n >> 11)) * 0xFB43A483) & 0xFFFFFFFF
        return e, (m >> 19) & 0xFF
    if algo == 3:
        e = (t + 0xE5939839) & 0xFFFFFFFF
        n = ((_rotl32(e, 11) ^ e) + 0x2965C351) & 0xFFFFFFFF
        m = ((n ^ (n >> 12)) * 0x0228CE65) & 0xFFFFFFFF
        return e, (m >> 21) & 0xFF
    if algo == 4:
        e = (((t * 0xAADAD1E9) & 0xFFFFFFFF) + 0xEC5E86A1) & 0xFFFFFFFF
        return e, _rotl32((e ^ (e >> 13)) & 0xFFFFFFFF, 32 - (e >> 27)) & 0xFF
    e = (t + 0xA645B893) & 0xFFFFFFFF
    n = (e * 0x6A077C9D) & 0xFFFFFFFF
    o = ((n ^ (n >> 16)) * 0xD6EA4269) & 0xFFFFFFFF
    return e, (((o ^ (o >> 12)) + (e >> 7)) & 0xFFFFFFFF) >> 8 & 0xFF


def decode_xhamster_v2(encoded: str, config: Optional[XhCipherConfig] = None) -> Optional[str]:
    """Decode an xHamster v2 custom-Base64 + 6-PRNG obfuscated string. Returns ``None`` if invalid."""
    if not isinstance(encoded, str):
        return None
    length = len(encoded)
    if length == 0 or (length & 3) == 1:
        return None
    cfg = config or _ACTIVE_XH_V2_CONFIG
    lookup = cfg.lookup
    raw = bytearray()
    for pos in range(0, length, 4):
        chunk = encoded[pos : pos + 4]
        chunk_len = len(chunk)
        acc = 0
        for j in range(4):
            if j < chunk_len:
                idx = lookup.get(chunk[j], -1)
                if idx < 0:
                    return None
            else:
                idx = 0
            acc = (acc << 6) | idx
        for j in range(chunk_len - 1):
            raw.append((acc >> (16 - 8 * j)) & 0xFF)
    if len(raw) <= 5:
        return None

    body_len = len(raw) - 4
    key = cfg.key
    footer = raw[body_len] | (raw[body_len + 1] << 8) | (raw[body_len + 2] << 16) | (raw[body_len + 3] << 24)
    a = (footer ^ key) & 0xFFFFFFFF
    algo = cfg.order[(((a * 0xE8980BA3) & 0xFFFFFFFF) >> 16) % 6]
    state = (a + key) & 0xFFFFFFFF

    dec = bytearray(body_len)
    for idx in range(body_len):
        state, kb = _prng_v2_step(algo, state)
        dec[idx] = raw[idx] ^ kb

    payload = dec[:-1]
    if not payload or not all(32 <= b <= 126 for b in payload):
        return None

    checksum = key
    for b in payload:
        checksum = ((checksum ^ b) * 0x7B18FB91) & 0xFFFFFFFF
    if (checksum >> 24) != dec[-1]:
        return None
    return payload.decode("ascii")


def _parse_xh_v2_config_dict(data: Any) -> Optional[XhCipherConfig]:
    if not isinstance(data, dict):
        return None
    key = data.get("key")
    table = data.get("table")
    order = data.get("order")
    cfg_id = data.get("id", 0)
    if not (isinstance(key, int) and not isinstance(key, bool)):
        return None
    if not (isinstance(table, str) and len(table) == 64 and len(set(table)) == 64):
        return None
    if not (
        isinstance(order, list)
        and len(order) == 6
        and all(isinstance(x, int) and not isinstance(x, bool) and 0 <= x <= 5 for x in order)
    ):
        return None
    if not (isinstance(cfg_id, int) and not isinstance(cfg_id, bool)):
        cfg_id = 0
    return _build_xh_v2_config(cfg_id, key, table, tuple(order))


def _decode_js_obfuscator_b64(token: str) -> Optional[str]:
    out = bytearray()
    i = 0
    acc = 0
    for ch in token:
        n = _JS_OBF_B64_LOOKUP.get(ch, -1)
        if n < 0:
            return None
        acc = ((acc << 6) | n) if (i & 3) else n
        if i & 3:
            out.append((acc >> ((-2 * (i + 1)) & 6)) & 0xFF)
        i += 1
    try:
        return out.decode("utf-8")
    except UnicodeDecodeError:
        return None


def extract_xhamster_v2_config_from_js(js_text: str) -> Optional[XhCipherConfig]:
    """Locate the v2 cipher config JSON (``{id, key, table, order}``) inside an ``xplayer.js`` bundle."""
    if not isinstance(js_text, str) or not js_text:
        return None

    regions: List[str] = []
    for marker in ("0xe8980ba3", "0x7b18fb91"):
        idx = js_text.find(marker)
        if idx != -1:
            regions.append(js_text[max(0, idx - 8192) : min(len(js_text), idx + 8192)])
    regions.append(js_text)

    seen_tokens: Set[str] = set()
    for region in regions:
        for raw_m in _XH_RAW_CFG_JSON_RE.finditer(region):
            try:
                parsed = json.loads(raw_m.group(0))
            except (ValueError, TypeError):
                continue
            cfg = _parse_xh_v2_config_dict(parsed)
            if cfg is not None:
                return cfg

        for m in _XH_QUOTED_B64_RE.finditer(region):
            token = m.group(1)
            if token in seen_tokens:
                continue
            seen_tokens.add(token)

            candidates: List[str] = []
            swapped = _decode_js_obfuscator_b64(token)
            if swapped:
                candidates.append(swapped)
            try:
                padded = token + ("=" * ((4 - len(token) % 4) % 4))
                std_dec = base64.b64decode(padded, validate=False).decode("utf-8")
                if std_dec and std_dec != swapped:
                    candidates.append(std_dec)
            except Exception:
                pass

            for dec in candidates:
                if not dec.startswith("{") or '"table"' not in dec:
                    continue
                try:
                    parsed = json.loads(dec)
                except (ValueError, TypeError):
                    continue
                cfg = _parse_xh_v2_config_dict(parsed)
                if cfg is not None:
                    return cfg
    return None


def _extract_xplayer_script_urls(html: str) -> List[str]:
    if not isinstance(html, str) or not html:
        return []
    urls: List[str] = []
    seen: Set[str] = set()
    for m in _XH_XPLAYER_SCRIPT_RE.finditer(html):
        raw = html_lib.unescape(m.group(1)).strip()
        if not raw:
            continue
        if raw.startswith("//"):
            raw = f"https:{raw}"
        elif raw.startswith("/"):
            raw = f"{XH_ORIGIN}{raw}"
        low = raw.lower()
        if "/locales/" in low or raw in seen:
            continue
        if is_media_url(raw, "xhamster"):
            seen.add(raw)
            urls.append(raw)
    return urls


async def _refresh_xhamster_v2_config_from_html(
    ctx: TaskHttpContext,
    html: str,
    referer: str,
    timeout: float,
) -> Optional[XhCipherConfig]:
    global _ACTIVE_XH_V2_CONFIG
    script_urls = _extract_xplayer_script_urls(html)
    if not script_urls:
        return None

    loop = asyncio.get_running_loop()
    lock = _XH_REFRESH_LOCKS.get(loop)
    if lock is None:
        lock = asyncio.Lock()
        _XH_REFRESH_LOCKS[loop] = lock

    async with lock:
        for script_url in script_urls[:2]:
            if script_url in _XH_SCRIPT_CONFIG_CACHE:
                cached = _XH_SCRIPT_CONFIG_CACHE[script_url]
                if cached is not None:
                    _ACTIVE_XH_V2_CONFIG = cached
                    return cached
                continue
            res, _ = await ctx.fetch_with_pow(
                script_url,
                headers=_xh_headers(referer),
                timeout=timeout,
                max_retries=1,
                log_label="xHamster xplayer.js 密钥配置",
            )
            if res is None or res.status_code >= 400 or not res.text:
                continue
            cfg = extract_xhamster_v2_config_from_js(res.text)
            if len(_XH_SCRIPT_CONFIG_CACHE) >= _XH_SCRIPT_CACHE_MAX:
                _XH_SCRIPT_CONFIG_CACHE.clear()
            _XH_SCRIPT_CONFIG_CACHE[script_url] = cfg
            if cfg is not None:
                _ACTIVE_XH_V2_CONFIG = cfg
                return cfg
    return None


def decode_xhamster_rev(raw_rev: Any, *, v2_config: Optional[XhCipherConfig] = None) -> Dict[str, str]:
    """Decode ``window.initials.xplayerRev`` into a ``source_key -> cdn_subdomain`` map."""
    if isinstance(raw_rev, dict):
        return {k: v for k, v in raw_rev.items() if isinstance(k, str) and isinstance(v, str)}
    if not isinstance(raw_rev, str) or not raw_rev.strip():
        return {}
    decoded = decode_xhamster_v2(raw_rev.strip(), config=v2_config)
    if decoded is None:
        decoded = decode_xhamster_hex(raw_rev.strip())
    if not decoded:
        return {}
    try:
        parsed = json.loads(decoded)
    except (ValueError, TypeError):
        return {}
    if not isinstance(parsed, dict):
        return {}
    return {k: v for k, v in parsed.items() if isinstance(k, str) and isinstance(v, str)}


def _replace_url_subdomain(url: str, subdomain: str) -> str:
    if not url or not subdomain or not _XH_SUBDOMAIN_LABEL_RE.fullmatch(subdomain):
        return url
    proto_rel = url.startswith("//")
    work = f"https:{url}" if proto_rel else url
    try:
        parsed = urllib.parse.urlsplit(work)
    except ValueError:
        return url
    host = (parsed.hostname or "").strip()
    if not host:
        return url
    parts = host.split(".")
    if len(parts) < 2:
        return url
    parts[0] = subdomain
    netloc = ".".join(parts)
    if parsed.port is not None:
        netloc = f"{netloc}:{parsed.port}"
    rebuilt = urllib.parse.urlunsplit((parsed.scheme, netloc, parsed.path, parsed.query, parsed.fragment))
    return rebuilt.removeprefix("https:") if proto_rel else rebuilt


def apply_xhamster_rev(sources: Any, rev_map: Optional[Dict[str, str]], _path: Tuple[str, ...] = ()) -> Any:
    """Apply ``xplayerRev`` CDN subdomain overrides to decoded ``xplayerSettings.sources``."""
    if not isinstance(sources, (dict, list)) or not isinstance(rev_map, dict) or not rev_map:
        return sources
    if isinstance(sources, list):
        return [apply_xhamster_rev(item, rev_map, _path + (str(idx),)) for idx, item in enumerate(sources)]

    out: Dict[str, Any] = {}
    for k, v in sources.items():
        if isinstance(v, (dict, list)):
            out[k] = apply_xhamster_rev(v, rev_map, _path + (k,))
        elif k in ("url", "fallback") and isinstance(v, str):
            rev_key: Optional[str] = None
            if len(_path) >= 2:
                section, codec = _path[0], _path[1]
                if section == "hls":
                    rev_key = f"hls.{codec}" if k == "url" else f"hls.{codec}.fallback"
                elif section == "standard":
                    raw_q = sources.get("quality")
                    q = raw_q if isinstance(raw_q, str) and raw_q else (_path[2] if len(_path) > 2 else "")
                    if q:
                        rev_key = f"standard.{codec}.{q}.{'prime' if k == 'url' else 'fallback'}"
            sub = rev_map.get(rev_key) if rev_key else None
            out[k] = _replace_url_subdomain(v, sub) if isinstance(sub, str) and sub else v
        else:
            out[k] = v
    return out


def decode_xhamster_url(value: str, *, v2_config: Optional[XhCipherConfig] = None) -> str:
    """Decode an xHamster obfuscated URL (v2 Base64, legacy full hex, or legacy first path token)."""
    if not isinstance(value, str) or not value:
        return value
    direct = decode_xhamster_v2(value, config=v2_config)
    if direct is None:
        direct = decode_xhamster_hex(value)
    if direct is not None:
        return f"https:{direct}" if direct.startswith("//") else direct

    work = f"https:{value}" if value.startswith("//") else value
    scheme_pos = work.find("://")
    slash_pos = work.find("/", scheme_pos + 3) if scheme_pos != -1 else work.find("/")
    if slash_pos != -1 and slash_pos + 1 < len(work):
        start = slash_pos + 1
        next_slash = work.find("/", start)
        next_comma = work.find(",", start)
        if next_slash != -1 and next_comma != -1:
            end = min(next_slash, next_comma)
        elif next_slash != -1:
            end = next_slash
        elif next_comma != -1:
            end = next_comma
        else:
            end = -1
        if end > start:
            seg = work[start:end]
            decoded_seg = decode_xhamster_v2(seg, config=v2_config)
            if decoded_seg is None:
                decoded_seg = decode_xhamster_hex(seg)
            if decoded_seg is not None:
                return work[:start] + decoded_seg + work[end:]

    return work


def decode_xhamster_sources(
    obj: Any,
    *,
    rev_map: Optional[Dict[str, str]] = None,
    v2_config: Optional[XhCipherConfig] = None,
) -> Any:
    """Recursively decrypt ``url`` and ``fallback`` entries inside ``xplayerSettings.sources``."""
    def _walk(node: Any) -> Any:
        if isinstance(node, list):
            return [_walk(item) for item in node]
        if isinstance(node, dict):
            out: Dict[str, Any] = {}
            for k, v in node.items():
                if isinstance(v, (dict, list)):
                    out[k] = _walk(v)
                elif k in ("url", "fallback") and isinstance(v, str):
                    out[k] = decode_xhamster_url(v, v2_config=v2_config)
                else:
                    out[k] = v
            return out
        return node

    decoded = _walk(obj)
    return apply_xhamster_rev(decoded, rev_map) if rev_map else decoded


def _is_http_url(url: str) -> bool:
    low = url.lower()
    return low.startswith("https://") or low.startswith("http://")


def _has_any_raw_source_url(obj: Any) -> bool:
    if isinstance(obj, list):
        return any(_has_any_raw_source_url(item) for item in obj)
    if isinstance(obj, dict):
        for k, v in obj.items():
            if k in ("url", "fallback") and isinstance(v, str) and v.strip():
                return True
            if isinstance(v, (dict, list)) and _has_any_raw_source_url(v):
                return True
    return False


# ---------------------------------------------------------------------------
# window.initials JSON extraction
# ---------------------------------------------------------------------------
def _extract_balanced_brace(text: str, start_idx: int) -> Optional[str]:
    if start_idx < 0 or start_idx >= len(text) or text[start_idx] != "{":
        return None
    depth = 0
    quote: Optional[str] = None
    escaped = False
    for idx in range(start_idx, len(text)):
        ch = text[idx]
        if quote is not None:
            if escaped:
                escaped = False
            elif ch == "\\":
                escaped = True
            elif ch == quote:
                quote = None
            continue
        if ch in ('"', "'"):
            quote = ch
            continue
        if ch == "{":
            depth += 1
        elif ch == "}":
            depth -= 1
            if depth == 0:
                return text[start_idx : idx + 1]
    return None


def extract_xhamster_initials(html: str) -> Optional[Dict[str, Any]]:
    """Extract and parse the ``window.initials = {...}`` JSON payload from any xHamster page."""
    if not html:
        return None
    m = _XH_INITIALS_RE.search(html)
    if not m:
        return None
    brace_start = m.end() - 1
    try:
        obj, _ = json.JSONDecoder().raw_decode(html, brace_start)
        if isinstance(obj, dict):
            return obj
    except (ValueError, TypeError):
        pass
    segment = _extract_balanced_brace(html, brace_start)
    if not segment:
        return None
    try:
        parsed = json.loads(segment)
        return parsed if isinstance(parsed, dict) else None
    except json.JSONDecodeError:
        return None


# ---------------------------------------------------------------------------
# Target URL builders, canonicalization, and type resolution
# ---------------------------------------------------------------------------
def build_xhamster_list_url(username: Optional[str], target_type: str, page: int = 1) -> str:
    t = (target_type or "creator").strip().lower()
    p = max(1, int(page or 1))
    if t == "favorites":
        return f"{XH_ORIGIN}/my/favorites/videos" if p == 1 else f"{XH_ORIGIN}/my/favorites/videos?page={p}"
    quoted = urllib.parse.quote((username or "").strip(), safe="")
    if t in {"user", "users"}:
        return f"{XH_ORIGIN}/users/{quoted}/videos" if p == 1 else f"{XH_ORIGIN}/users/{quoted}/videos/{p}"
    if t == "pornstar":
        return f"{XH_ORIGIN}/pornstars/{quoted}/newest" if p == 1 else f"{XH_ORIGIN}/pornstars/{quoted}/newest/{p}"
    if t == "channel":
        return f"{XH_ORIGIN}/channels/{quoted}/newest" if p == 1 else f"{XH_ORIGIN}/channels/{quoted}/newest/{p}"
    # Default: creator (including legacy "model" fallback)
    return f"{XH_ORIGIN}/creators/{quoted}/newest" if p == 1 else f"{XH_ORIGIN}/creators/{quoted}/newest/{p}"


def build_xhamster_shorts_list_url(username: Optional[str], target_type: str, page: int = 1) -> str:
    t = (target_type or "creator").strip().lower()
    if t == "favorites":
        return ""
    raw = (username or "").strip()
    if not raw or raw == "_currentUser_":
        return ""
    p = max(1, int(page or 1))
    quoted = urllib.parse.quote(raw, safe="")
    if t in {"user", "users"}:
        base = f"{XH_ORIGIN}/users/{quoted}/shorts"
    elif t == "pornstar":
        base = f"{XH_ORIGIN}/pornstars/{quoted}/shorts"
    elif t == "channel":
        base = f"{XH_ORIGIN}/channels/{quoted}/shorts"
    else:
        base = f"{XH_ORIGIN}/creators/{quoted}/shorts"
    return base if p == 1 else f"{base}/{p}"


def build_xhamster_profile_url(username: Optional[str], target_type: str) -> str:
    t = (target_type or "creator").strip().lower()
    quoted = urllib.parse.quote((username or "").strip(), safe="")
    if t in {"user", "users"}:
        return f"{XH_ORIGIN}/users/{quoted}"
    if t == "pornstar":
        return f"{XH_ORIGIN}/pornstars/{quoted}"
    if t == "channel":
        return f"{XH_ORIGIN}/channels/{quoted}"
    return f"{XH_ORIGIN}/creators/{quoted}"


XH_SUBSCRIBE_API_URL = f"{XH_ORIGIN}/api/front/subscribe/entity"
XH_DEFAULT_CSRF_TOKEN = "1"


def _build_xh_subscribe_action_from_props(props: Any) -> Optional[SubscribeAction]:
    if not isinstance(props, dict):
        return None
    model_name = str(props.get("modelName") or "").strip()
    if model_name == "shortUserModel":
        model_name = "userModel"
    raw_id = props.get("id")
    if isinstance(raw_id, bool):
        return None
    try:
        entity_id = int(raw_id)
    except (TypeError, ValueError):
        return None
    if not model_name or entity_id <= 0:
        return None
    return SubscribeAction(
        subscribe_url=XH_SUBSCRIBE_API_URL,
        already_subscribed=bool(props.get("subscribed")),
        login_required=False,
        creator_id=f"{model_name}:{entity_id}",
        site="xhamster",
        entity_model=model_name,
        entity_id=entity_id,
    )


def extract_xhamster_subscribe_action(initials: Optional[Dict[str, Any]]) -> Optional[SubscribeAction]:
    """Extract xHamster subscribe button metadata from list, profile, or video ``window.initials``."""
    if not isinstance(initials, dict):
        return None

    candidate_containers = (
        initials.get("infoComponent"),
        (initials.get("layoutPage") or {}).get("channelLandingInfoProps")
        if isinstance(initials.get("layoutPage"), dict)
        else None,
        initials.get("subscriptionComponent"),
    )
    for container in candidate_containers:
        if not isinstance(container, dict):
            continue
        buttons = container.get("subscribeButtonsProps")
        if isinstance(buttons, dict):
            action = _build_xh_subscribe_action_from_props(buttons.get("subscribeButtonProps"))
            if action is not None:
                return action
        action = _build_xh_subscribe_action_from_props(container.get("subscribeButtonProps"))
        if action is not None:
            return action

    # Fallback for /users/<slug>/videos profile pages where only `profile` carries userModel + id.
    profile = initials.get("profile")
    if isinstance(profile, dict) and str(profile.get("modelName") or "").strip() == "userModel":
        raw_id = profile.get("id")
        if not isinstance(raw_id, bool):
            try:
                user_id = int(raw_id)
            except (TypeError, ValueError):
                user_id = 0
            if user_id > 0:
                return SubscribeAction(
                    subscribe_url=XH_SUBSCRIBE_API_URL,
                    already_subscribed=bool(profile.get("isSubscribed") or profile.get("subscribed")),
                    login_required=False,
                    creator_id=f"userModel:{user_id}",
                    site="xhamster",
                    entity_model="userModel",
                    entity_id=user_id,
                )
    return None


def extract_xhamster_subscribe_action_from_html(html: str) -> Optional[SubscribeAction]:
    return extract_xhamster_subscribe_action(extract_xhamster_initials(html))


async def subscribe_xhamster_from_action(
    ctx: TaskHttpContext,
    action: Optional[SubscribeAction],
    *,
    referer_url: str = "",
    label: str = "",
    timeout: float = 15.0,
) -> SubscribeResult:
    """Invoke xHamster's ``/api/front/subscribe/entity`` endpoint with double-submit CSRF."""
    if action is None or not action.entity_model or action.entity_id <= 0:
        return SubscribeResult(ok=False, status="not_found", message="页面未找到 xHamster 订阅信息")
    if action.already_subscribed:
        return SubscribeResult(ok=True, status="already_subscribed", message="已订阅")
    has_configured_cookie = (
        bool(getattr(ctx, "base_cookies", None))
        if hasattr(ctx, "base_cookies")
        else bool(ctx.cookie_string().strip())
    )
    if not has_configured_cookie or not ctx.cookie_string().strip():
        return SubscribeResult(ok=False, status="login_required", message="未配置 xHamster Cookie，无法自动订阅")

    merged_cookies = ctx.merged_cookies() if hasattr(ctx, "merged_cookies") else {}
    csrf_token = str(merged_cookies.get("x_csrf_token") or "").strip()
    if not csrf_token:
        csrf_token = XH_DEFAULT_CSRF_TOKEN
        if hasattr(ctx, "deleted_cookies") and isinstance(ctx.deleted_cookies, set):
            ctx.deleted_cookies.discard("x_csrf_token")
        if hasattr(ctx, "session_cookies") and isinstance(ctx.session_cookies, dict):
            ctx.session_cookies["x_csrf_token"] = csrf_token

    entity_model = "userModel" if action.entity_model == "shortUserModel" else action.entity_model
    payload = {
        "entityModel": entity_model,
        "entityID": int(action.entity_id),
        "state": True,
    }
    headers = {
        "Content-Type": "text/plain;charset=UTF-8",
        "X-Requested-With": "XMLHttpRequest",
        "X-CSRF-Token": csrf_token,
        "Origin": XH_ORIGIN,
        "Referer": referer_url or f"{XH_ORIGIN}/",
        "Accept": "*/*",
    }
    res, err = await ctx.fetch_with_pow(
        XH_SUBSCRIBE_API_URL,
        method="POST",
        data=json.dumps(payload, separators=(",", ":")),
        headers=headers,
        timeout=max(5.0, float(timeout)),
        max_retries=1,
        log_label=f"xHamster 订阅 {label or action.creator_id or '博主'}",
    )
    if res is None:
        return SubscribeResult(ok=False, status="failed", message=err or "xHamster 订阅请求失败")

    parsed: Any = None
    if (res.text or "").strip():
        try:
            parsed = json.loads(res.text)
        except (ValueError, TypeError):
            parsed = None

    def _extract_msg_and_extras(obj: Any) -> Tuple[str, Dict[str, Any]]:
        if isinstance(obj, dict):
            ex = obj.get("extras") if isinstance(obj.get("extras"), dict) else {}
            msg = str(obj.get("message") or obj.get("error") or ex.get("message") or "").strip()
            return msg, ex
        if isinstance(obj, list) and obj and isinstance(obj[0], dict):
            ex = obj[0].get("extras") if isinstance(obj[0].get("extras"), dict) else {}
            msg = str(ex.get("message") or obj[0].get("message") or obj[0].get("error") or "").strip()
            return msg, ex
        return "", {}

    message, extras = _extract_msg_and_extras(parsed)
    lower_msg = message.lower()

    if res.status_code in {401, 403}:
        if extras.get("showCaptcha"):
            return SubscribeResult(ok=False, status="failed", message="xHamster 订阅触发人机验证，请稍后重试")
        return SubscribeResult(ok=False, status="login_required", message=message or "xHamster Cookie 未登录或已失效")
    if res.status_code >= 400:
        if "already" in lower_msg and "subscrib" in lower_msg:
            return SubscribeResult(ok=True, status="already_subscribed", message=message or "已订阅")
        if any(tok in lower_msg for tok in ("login", "log in", "sign in", "authorized", "guest", "auth")):
            return SubscribeResult(ok=False, status="login_required", message=message or "xHamster Cookie 未登录或已失效")
        return SubscribeResult(ok=False, status="failed", message=message or f"HTTP {res.status_code}")

    if isinstance(parsed, list):
        raw_result = extras.get("result")
        user_type = str(extras.get("userType") or "").strip().lower()
        user_id = extras.get("userId")
        if raw_result is True:
            return SubscribeResult(ok=True, status="subscribed", message=message or "Subscribed.")
        if "already" in lower_msg and "subscrib" in lower_msg:
            return SubscribeResult(ok=True, status="already_subscribed", message=message or "已订阅")
        if user_type == "guest" or user_id in (None, 0, "") or any(
            tok in lower_msg for tok in ("login", "log in", "sign in", "authorized", "guest", "auth")
        ):
            return SubscribeResult(ok=False, status="login_required", message=message or "xHamster Cookie 未登录或已失效")
        return SubscribeResult(ok=False, status="failed", message=message or "xHamster 订阅未成功")

    if isinstance(parsed, dict):
        if parsed.get("error") and not parsed.get("message"):
            if "already" in lower_msg and "subscrib" in lower_msg:
                return SubscribeResult(ok=True, status="already_subscribed", message=message or "已订阅")
            if any(tok in lower_msg for tok in ("login", "log in", "sign in", "authorized", "guest", "auth")):
                return SubscribeResult(ok=False, status="login_required", message=message or "xHamster Cookie 未登录或已失效")
            return SubscribeResult(ok=False, status="failed", message=message or "xHamster 订阅未成功")
        if "already" in lower_msg and "subscrib" in lower_msg:
            return SubscribeResult(ok=True, status="already_subscribed", message=message or "已订阅")
        return SubscribeResult(ok=True, status="subscribed", message=message or "Subscribed.")

    return SubscribeResult(ok=False, status="failed", message="订阅响应不是有效 JSON")


def parse_xhamster_target_from_url(url: str) -> Optional[Tuple[str, str]]:
    """Extract ``(target_type, username)`` from an xHamster profile/list URL."""
    if not url:
        return None
    try:
        parsed = urllib.parse.urlparse(url)
    except ValueError:
        return None
    parts = [urllib.parse.unquote(p).strip() for p in parsed.path.strip("/").split("/") if p]
    if not parts:
        return None
    head = parts[0].lower()
    if head == "my" and len(parts) >= 2 and parts[1].lower() == "favorites":
        return "favorites", "_currentUser_"
    if len(parts) < 2:
        return None
    slug = parts[1].strip()
    if not slug:
        return None
    if head == "creators":
        return "creator", slug
    if head == "pornstars":
        return "pornstar", slug
    if head == "users":
        if slug.lower() == "profiles":
            return ("users", parts[2].strip()) if len(parts) >= 3 and parts[2].strip() else None
        return "users", slug
    if head == "channels":
        return "channel", slug
    return None


def _build_xhamster_paged_url(initial_url: str, target_type: Optional[str], page_num: int) -> str:
    p = max(1, int(page_num))
    if p <= 1:
        return initial_url
    parsed = urllib.parse.urlparse(initial_url)
    path = parsed.path.rstrip("/")
    norm_type = (target_type or "").strip().lower()
    if norm_type == "favorites" or "/my/favorites" in path.lower():
        qs = dict(urllib.parse.parse_qsl(parsed.query))
        qs["page"] = str(p)
        return urllib.parse.urlunparse(parsed._replace(query=urllib.parse.urlencode(qs)))
    # Strip trailing numeric page segment if present
    clean_path = re.sub(r"/\d+$", "", path)
    return urllib.parse.urlunparse(parsed._replace(path=f"{clean_path}/{p}"))


def _extract_linked_creator_from_user_initials(
    initials: Dict[str, Any],
) -> Optional[Tuple[str, str, str, str, str]]:
    """Return ``(target_type, creator_slug, list_url, display_name, avatar_url)`` if linked."""
    sec = initials.get("pornstarSectionComponent")
    if not isinstance(sec, dict):
        return None
    pornstar = sec.get("pornstar")
    if not isinstance(pornstar, dict):
        return None
    page_url = str(pornstar.get("pageURL") or pornstar.get("url") or "").strip()
    parsed = parse_xhamster_target_from_url(page_url)
    if parsed and parsed[0] in {"creator", "pornstar"} and parsed[1]:
        display_name = html_lib.unescape(str(pornstar.get("name") or "").strip())
        avatar_url = (
            _normalize_thumb_url(pornstar.get("imageUserAvatarUrl"))
            or _normalize_thumb_url(pornstar.get("imageThumbUrl"))
            or _normalize_thumb_url(pornstar.get("thumbUrl"))
            or _normalize_thumb_url(pornstar.get("logoThumbUrl"))
        )
        return parsed[0], parsed[1], build_xhamster_list_url(parsed[1], parsed[0], page=1), display_name, avatar_url
    return None


async def resolve_xhamster_linked_creator(
    ctx: TaskHttpContext,
    username: str,
    timeout: float = 15.0,
) -> Optional[Tuple[str, str, str]]:
    """Probe ``/users/<username>`` to discover a linked creator/pornstar page."""
    detailed = await resolve_xhamster_linked_creator_with_profile(ctx, username, timeout=timeout)
    if detailed is None:
        return None
    return detailed[0], detailed[1], detailed[2]


async def resolve_xhamster_linked_creator_with_profile(
    ctx: TaskHttpContext,
    username: str,
    timeout: float = 15.0,
) -> Optional[Tuple[str, str, str, str, str]]:
    """Probe ``/users/<username>`` to discover a linked creator/pornstar page with profile metadata."""
    norm_user = (username or "").strip()
    if not norm_user or norm_user == "_currentUser_":
        return None
    profile_url = build_xhamster_profile_url(norm_user, "users")
    res, _ = await ctx.fetch_with_pow(
        profile_url,
        headers=_xh_headers(),
        timeout=max(5.0, float(timeout)),
        max_retries=1,
        log_label=f"查询 xHamster 关联创作者 {norm_user}",
    )
    if res is None or res.status_code >= 400:
        return None
    initials = extract_xhamster_initials(res.text)
    if not initials:
        return None
    return _extract_linked_creator_from_user_initials(initials)


class XhFirstPages:
    """One-shot handoff between target detection and scanning in a single manual job."""

    MAX_BYTES = 8 * 1024 * 1024
    MAX_AGE_SECONDS = 60.0

    def __init__(self) -> None:
        self._pages: Dict[str, Tuple[float, PowFetchResult]] = {}
        self._bytes = 0

    def remember(self, url: str, response: PowFetchResult) -> None:
        if response.status_code != 200 or response.final_url != url or url in self._pages:
            return
        size = sys.getsizeof(response.text)
        if self._bytes + size <= self.MAX_BYTES:
            self._pages[url] = (time.monotonic(), response)
            self._bytes += size

    def take(self, url: str) -> Optional[PowFetchResult]:
        entry = self._pages.pop(url, None)
        if entry is None:
            return None
        saved_at, response = entry
        self._bytes -= sys.getsizeof(response.text)
        return response if time.monotonic() - saved_at < self.MAX_AGE_SECONDS else None

    def clear(self) -> None:
        self._pages.clear()
        self._bytes = 0


async def resolve_xhamster_target_with_profile(
    ctx: TaskHttpContext,
    username: str,
    hinted_type: Optional[str] = None,
    timeout: float = 15.0,
    *,
    first_pages: Optional[XhFirstPages] = None,
) -> Optional[Tuple[str, str, str, str]]:
    """Resolve ``(target_type, canonical_username, display_name, avatar_url)`` for an xHamster target."""
    norm_user = (username or "").strip()
    if not norm_user or norm_user == "_currentUser_":
        return None

    ordered: List[str] = []
    hint = (hinted_type or "").strip().lower()
    if hint in {"creator", "pornstar", "channel", "users"}:
        ordered.append(hint)
    for cand in ("creator", "pornstar", "channel", "users"):
        if cand not in ordered:
            ordered.append(cand)

    for cand in ordered:
        if ctx.cancel_event.is_set():
            return None
        url = build_xhamster_list_url(norm_user, cand, page=1)
        res, _ = await ctx.fetch_with_pow(
            url,
            headers=_xh_headers(),
            timeout=max(5.0, float(timeout)),
            max_retries=1,
            log_label=f"识别 xHamster 目标 {norm_user}",
        )
        if res is None or res.status_code >= 400:
            continue
        final_path = urllib.parse.urlparse(res.final_url or "").path.strip("/").lower()
        if cand == "users" and (final_path.startswith("users/profiles/") or "/videos" not in f"/{final_path}"):
            continue
        detected = parse_xhamster_target_from_url(res.final_url)
        if detected and detected[0] in {"creator", "pornstar", "users", "channel"}:
            det_type, det_user = detected[0], detected[1] or norm_user
            initials = extract_xhamster_initials(res.text) or {}
            avatar_url, display_name = _extract_profile_meta_from_initials(initials, target_type=det_type)
            if det_type == "users":
                linked = await resolve_xhamster_linked_creator_with_profile(ctx, det_user, timeout=timeout)
                if linked is not None:
                    return linked[0], linked[1], linked[3] or display_name, linked[4] or avatar_url
            if first_pages is not None and det_type == cand and det_user == norm_user and initials:
                # A profile-only response can identify the user without containing a usable list.
                thumbs, _ = _extract_video_thumb_list_from_initials(initials, det_type)
                if thumbs:
                    first_pages.remember(url, res)
            return det_type, det_user, display_name, avatar_url
    return None


async def resolve_xhamster_target(
    ctx: TaskHttpContext,
    username: str,
    hinted_type: Optional[str] = None,
    timeout: float = 15.0,
) -> Optional[Tuple[str, str]]:
    """Resolve ``(target_type, canonical_username)`` for an xHamster target, upgrading bound users to creators."""
    resolved = await resolve_xhamster_target_with_profile(ctx, username, hinted_type=hinted_type, timeout=timeout)
    return (resolved[0], resolved[1]) if resolved else None


async def resolve_xhamster_target_type(
    ctx: TaskHttpContext,
    username: str,
    hinted_type: Optional[str] = None,
    timeout: float = 15.0,
) -> Optional[str]:
    resolved = await resolve_xhamster_target(ctx, username, hinted_type=hinted_type, timeout=timeout)
    return resolved[0] if resolved else None


# ---------------------------------------------------------------------------
# List-page parsing from window.initials
# ---------------------------------------------------------------------------
def _timestamp_to_ymd(raw: Any) -> str:
    if raw is None or isinstance(raw, bool):
        return ""
    if isinstance(raw, (int, float)):
        ts = int(raw)
        if ts > 1_000_000_000:
            try:
                return datetime.fromtimestamp(ts, tz=timezone.utc).strftime("%Y-%m-%d")
            except (OSError, OverflowError, ValueError):
                return ""
        return ""
    text = str(raw).strip()
    if text.isdigit() and len(text) >= 9:
        return _timestamp_to_ymd(int(text))
    return normalize_published_date(text)


def _normalize_thumb_url(raw: Any) -> str:
    if isinstance(raw, dict):
        for key in ("url", "src", "thumbURL", "thumbUrl", "avatarURL", "avatarUrl", "image", "default", "large", "medium"):
            cand = _normalize_thumb_url(raw.get(key))
            if cand:
                return cand
        for value in raw.values():
            if isinstance(value, str):
                cand = _normalize_thumb_url(value)
                if cand:
                    return cand
        return ""
    if not isinstance(raw, str):
        return ""
    url = raw.strip()
    if not url or url.startswith("data:"):
        return ""
    if url.startswith("//"):
        url = "https:" + url
    elif url.startswith("/"):
        url = urllib.parse.urljoin(XH_ORIGIN, url)
    if not url.startswith(("http://", "https://")):
        return ""
    return url


def _extract_profile_meta_from_initials(
    initials: Dict[str, Any],
    target_type: Optional[str] = None,
) -> Tuple[str, str]:
    """Return ``(avatar_url, display_name)`` from xHamster ``window.initials``."""
    avatar_url = ""
    display_name = ""

    def _pick_from_dict(d: Any) -> None:
        nonlocal avatar_url, display_name
        if not isinstance(d, dict):
            return
        if not display_name:
            for key in ("name", "displayName", "title", "pageTitle", "channelName", "pornstarName", "userName"):
                val = str(d.get(key) or "").strip()
                if val and val.lower() not in {"xhamster", "videos", "favorites"}:
                    display_name = html_lib.unescape(val)
                    break
        if not avatar_url:
            for key in (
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
            ):
                cand = _normalize_thumb_url(d.get(key))
                if cand:
                    avatar_url = cand
                    break

    norm_type = (target_type or "").strip().lower()
    if norm_type == "favorites":
        _pick_from_dict(initials.get("profile"))
        return avatar_url, display_name or "xHamster Favorites"

    info_comp = initials.get("infoComponent") if isinstance(initials.get("infoComponent"), dict) else {}
    layout_page = initials.get("layoutPage") if isinstance(initials.get("layoutPage"), dict) else {}
    channel_landing = (
        layout_page.get("channelLandingInfoProps")
        if isinstance(layout_page.get("channelLandingInfoProps"), dict)
        else {}
    )
    candidates = [
        initials.get("profile"),
        initials.get("userProfile"),
        initials.get("profileModel"),
        info_comp.get("pornstarTop"),
        info_comp.get("displayUserModel"),
        info_comp.get("pornstar"),
        info_comp.get("creator"),
        info_comp.get("channel"),
        info_comp.get("channelModel"),
        info_comp.get("user"),
        info_comp.get("model"),
        info_comp.get("entity"),
        info_comp,
        channel_landing.get("sponsorChannel"),
        channel_landing,
        layout_page.get("channel"),
        layout_page.get("pornstar"),
        layout_page.get("creator"),
        layout_page.get("user"),
        layout_page.get("entity"),
        initials.get("creator"),
        initials.get("pornstar"),
        initials.get("channel"),
        initials.get("user"),
        initials.get("entity"),
    ]
    for cand in candidates:
        _pick_from_dict(cand)
        if avatar_url and display_name:
            break

    # Strip boilerplate suffixes like " Porn Videos" or " - xHamster"
    if display_name:
        display_name = re.sub(r"\s*[-|]\s*xhamster.*$", "", display_name, flags=re.IGNORECASE).strip()
        display_name = re.sub(r"\s+porn\s+videos?$", "", display_name, flags=re.IGNORECASE).strip()

    return avatar_url, display_name


def _extract_video_thumb_list_from_initials(
    initials: Dict[str, Any],
    target_type: Optional[str] = None,
    *,
    is_shorts_list: bool = False,
) -> Tuple[List[Dict[str, Any]], Optional[int]]:
    """Locate the primary video thumb list and optional max page number in ``window.initials``."""
    norm_type = (target_type or "").strip().lower()
    max_pages: Optional[int] = None

    def _read_int(val: Any) -> Optional[int]:
        if isinstance(val, bool) or val is None:
            return None
        if isinstance(val, int) and val > 0:
            return val
        if isinstance(val, str) and val.strip().isdigit() and int(val.strip()) > 0:
            return int(val.strip())
        return None

    # Extract max page hints
    for key in ("maxVideoPages", "maxPages"):
        v = _read_int(initials.get(key))
        if v:
            max_pages = v
            break
    if max_pages is None:
        moments_comp = initials.get("momentsComponent") if isinstance(initials.get("momentsComponent"), dict) else None
        pagination_sources: List[Any] = [
            moments_comp.get("pagination") if (is_shorts_list and moments_comp) else None,
            initials.get("paginationComponent"),
            initials.get("paginationProps"),
            initials.get("pagination"),
            initials.get("favoritesVideoPaging"),
        ]
        for comp in pagination_sources:
            if isinstance(comp, dict):
                for pkey in ("lastPageNumber", "maxPages", "maxPage", "lastPage"):
                    v = _read_int(comp.get(pkey))
                    if v:
                        max_pages = v
                        break
            if max_pages is not None:
                break

    def _as_thumb_list(val: Any) -> List[Dict[str, Any]]:
        if isinstance(val, list):
            return [x for x in val if isinstance(x, dict)]
        if isinstance(val, dict):
            for k in ("videoThumbProps", "videos", "items", "models", "collection"):
                sub = val.get(k)
                if isinstance(sub, list):
                    return [x for x in sub if isinstance(x, dict)]
                if isinstance(sub, dict):
                    nested = _as_thumb_list(sub)
                    if nested:
                        return nested
        return []

    if is_shorts_list:
        moments_comp = initials.get("momentsComponent")
        if isinstance(moments_comp, dict):
            items = _as_thumb_list(moments_comp.get("videoListProps") or moments_comp)
            if max_pages is None and items and moments_comp.get("pagination") is None:
                max_pages = 1
            return items, max_pages
        for key in ("videoListComponent", "userVideoListComponent", "layoutPage"):
            items = _as_thumb_list(initials.get(key))
            if items:
                return items, max_pages
        return [], max_pages

    if norm_type == "favorites":
        for key in ("favoritesVideoCollection", "favoriteVideos", "videoListComponent", "layoutPage"):
            items = _as_thumb_list(initials.get(key))
            if items:
                return items, max_pages
        return [], max_pages

    if norm_type in {"user", "users"}:
        for key in ("videoListComponent", "userVideoListComponent", "layoutPage"):
            items = _as_thumb_list(initials.get(key))
            if items:
                return items, max_pages
        return [], max_pages

    # Creators, pornstars, channels
    candidate_paths: List[Any] = [
        (initials.get("trendingVideoSectionComponent") or {}).get("videoListProps")
        if isinstance(initials.get("trendingVideoSectionComponent"), dict)
        else None,
        (initials.get("newestVideoSectionComponent") or {}).get("videoListProps")
        if isinstance(initials.get("newestVideoSectionComponent"), dict)
        else None,
        (initials.get("publisherVideoSectionComponent") or {}).get("videoListProps")
        if isinstance(initials.get("publisherVideoSectionComponent"), dict)
        else None,
        (initials.get("layoutPage") or {}).get("videoListProps")
        if isinstance(initials.get("layoutPage"), dict)
        else None,
        initials.get("layoutPage"),
        initials.get("videoListComponent"),
        initials.get("channelVideoListComponent"),
    ]
    for cand in candidate_paths:
        items = _as_thumb_list(cand)
        if items:
            return items, max_pages

    return [], max_pages


_XH_AVATAR_USER_ID_RE = re.compile(r"/(\d{1,4})/(\d{3})/(\d{3})/avatar", re.IGNORECASE)


def _extract_user_id_from_avatar_url(url: str) -> Optional[int]:
    m = _XH_AVATAR_USER_ID_RE.search(str(url or ""))
    if not m:
        return None
    try:
        uid = int("".join(m.groups()))
        return uid if uid > 0 else None
    except ValueError:
        return None


def _extract_bound_user_from_initials(initials: Dict[str, Any]) -> Optional[Tuple[str, str]]:
    """Return ``(bound_slug, users_videos_url)`` when a creator page is linked to a ``/users/`` account."""
    info = initials.get("infoComponent")
    if not isinstance(info, dict):
        return None
    candidate_urls: List[str] = []
    display_user = info.get("displayUserModel")
    if isinstance(display_user, dict):
        candidate_urls.append(str(display_user.get("pageURL") or display_user.get("url") or ""))
    urls_map = info.get("urls")
    if isinstance(urls_map, dict):
        candidate_urls.append(str(urls_map.get("pornstarUrl") or ""))
    for raw_url in candidate_urls:
        parsed = parse_xhamster_target_from_url(raw_url.strip())
        if parsed and parsed[0] == "users" and parsed[1]:
            return parsed[1], build_xhamster_list_url(parsed[1], "users", page=1)
    return None


def _is_xhamster_thumb_unavailable(item: Dict[str, Any]) -> bool:
    """Return True for private/uploader-only/locked listing thumbnails that return HTTP 423."""
    icon = str(item.get("icon") or "").strip().lower()
    if icon in {"lock", "private"}:
        return True
    if item.get("isPrivate") is True or item.get("isLocked") is True:
        return True
    return False


@dataclass
class _ThumbSelection:
    positions: Set[int]  # Zero-based indices from parse_page_video_specs.
    slots: List[int]
    total: int = 0


def _parse_xhamster_thumb_items_with_stats(
    raw_thumbs: List[Dict[str, Any]],
    *,
    is_shorts_list: bool = False,
    selection: Optional[_ThumbSelection] = None,
) -> Tuple[List[Tuple[str, str, str, str, int]], int]:
    results: List[Tuple[str, str, str, str, int]] = []
    seen_vkeys: Set[str] = set()
    skipped_locked = 0
    if selection is not None:
        selection.total = len(raw_thumbs)
    for index, item in enumerate(raw_thumbs):
        if selection is not None and index not in selection.positions:
            continue
        if not isinstance(item, dict):
            continue
        if _is_xhamster_thumb_unavailable(item):
            skipped_locked += 1
            continue
        page_url = str(item.get("pageURL") or item.get("url") or "").strip()
        if page_url and page_url.startswith("/"):
            try:
                page_url = urllib.parse.urljoin(XH_ORIGIN, page_url)
            except ValueError:
                page_url = ""
        vkey = extract_xhamster_viewkey(page_url)
        if not vkey:
            id_slug = str(item.get("idHashSlug") or "").strip()
            if id_slug:
                vkey = id_slug
            elif item.get("id"):
                vkey = f"xh_{item['id']}"
        if not vkey or vkey in seen_vkeys:
            continue
        if not is_site_url(page_url, "xhamster") or extract_xhamster_viewkey(page_url) != vkey:
            page_url = build_xhamster_short_page_url(vkey) if is_shorts_list else build_xhamster_video_page_url(vkey)
        title = html_lib.unescape(str(item.get("title") or "").strip()) or f"未知标题_{vkey}"
        published_at = _timestamp_to_ymd(item.get("created"))
        raw_dur = item.get("duration")
        duration_seconds = max(0, int(raw_dur)) if isinstance(raw_dur, (int, float)) and not isinstance(raw_dur, bool) else 0
        seen_vkeys.add(vkey)
        if selection is not None:
            selection.slots.append(index + 1)
        results.append((vkey, page_url, title, published_at, duration_seconds))
    return results, skipped_locked


def _parse_xhamster_thumb_items(
    raw_thumbs: List[Dict[str, Any]],
    *,
    is_shorts_list: bool = False,
) -> List[Tuple[str, str, str, str, int]]:
    results, _ = _parse_xhamster_thumb_items_with_stats(raw_thumbs, is_shorts_list=is_shorts_list)
    return results


def _extract_shorts_discovery_from_initials(
    initials: Dict[str, Any],
) -> Tuple[Optional[str], List[Tuple[str, str, str, str, int]]]:
    """Return ``(shorts_listing_url, inline_short_cards)`` from ``momentsListComponent`` if present."""
    mlc = initials.get("momentsListComponent")
    if not isinstance(mlc, dict):
        return None, []
    raw_listing = str(mlc.get("listingUrl") or "").strip()
    if raw_listing.startswith("/"):
        try:
            raw_listing = urllib.parse.urljoin(XH_ORIGIN, raw_listing)
        except ValueError:
            raw_listing = ""
    listing_url = raw_listing if is_xhamster_shorts_list_url(raw_listing) else None
    raw_inline = mlc.get("videoThumbProps")
    inline_cards = (
        _parse_xhamster_thumb_items(raw_inline, is_shorts_list=True)
        if isinstance(raw_inline, list) and raw_inline
        else []
    )
    if not listing_url and not inline_cards:
        return None, []
    return listing_url, inline_cards


def _extract_user_shorts_url_from_html(html: str) -> Optional[str]:
    """Extract ``/users/<slug>/shorts`` from profile navigation tabs when count > 0."""
    if not isinstance(html, str) or "/shorts" not in html.lower():
        return None
    for m in _XH_USER_SHORTS_NAV_RE.finditer(html):
        href = html_lib.unescape(m.group(1)).strip()
        if href.startswith("/"):
            try:
                href = urllib.parse.urljoin(XH_ORIGIN, href)
            except ValueError:
                continue
        if not is_xhamster_shorts_list_url(href):
            continue
        inner = m.group(2) or ""
        cnt_m = _XH_NAV_COUNT_RE.search(inner)
        if cnt_m:
            raw_cnt = re.sub(r"[\s,]", "", cnt_m.group(1))
            if raw_cnt == "0":
                continue
        return href
    return None


def _extract_xhamster_page_data_full(
    html: str,
    target_type: Optional[str] = None,
    *,
    is_shorts_list: bool = False,
    selection: Optional[_ThumbSelection] = None,
) -> Tuple[
    Optional[List[Tuple[str, str, str, str, int]]],
    str,
    str,
    Optional[int],
    Optional[Tuple[str, str]],
    Optional[SubscribeAction],
    Optional[str],
    List[Tuple[str, str, str, str, int]],
    int,
]:
    """Return None for items when the page's list structure is unrecognized."""
    initials = extract_xhamster_initials(html)
    if not initials:
        return None, "", "", None, None, None, None, [], 0

    avatar_url, display_name = _extract_profile_meta_from_initials(initials, target_type=target_type)
    raw_thumbs, max_pages = _extract_video_thumb_list_from_initials(
        initials, target_type=target_type, is_shorts_list=is_shorts_list
    )
    bound_user = _extract_bound_user_from_initials(initials)
    subscribe_action = extract_xhamster_subscribe_action(initials)
    if is_shorts_list:
        shorts_listing_url, inline_shorts = None, []
    else:
        shorts_listing_url, inline_shorts = _extract_shorts_discovery_from_initials(initials)
        if not shorts_listing_url:
            shorts_listing_url = _extract_user_shorts_url_from_html(html)
    results, skipped_locked = _parse_xhamster_thumb_items_with_stats(
        raw_thumbs, is_shorts_list=is_shorts_list, selection=selection,
    )
    return (
        results,
        avatar_url,
        display_name,
        max_pages,
        bound_user,
        subscribe_action,
        shorts_listing_url,
        inline_shorts,
        skipped_locked,
    )


def _extract_xhamster_page_data(
    html: str,
    target_type: Optional[str] = None,
) -> Tuple[
    Optional[List[Tuple[str, str, str, str, int]]],
    str,
    str,
    Optional[int],
    Optional[Tuple[str, str]],
    Optional[SubscribeAction],
]:
    """Return None for the items when the page's list structure is unrecognized."""
    results, avatar_url, display_name, max_pages, bound_user, subscribe_action, _, _, _ = (
        _extract_xhamster_page_data_full(html, target_type=target_type, is_shorts_list=False)
    )
    return results, avatar_url, display_name, max_pages, bound_user, subscribe_action


def extract_xhamster_video_cards(
    html: str,
    target_type: Optional[str] = None,
    *,
    is_shorts_list: bool = False,
) -> Tuple[List[Tuple[str, str, str, str, int]], str, str, Optional[int]]:
    """Parse list HTML into ``(items, avatar_url, display_name, max_pages)``."""
    results, avatar_url, display_name, max_pages, _, _, _, _, _ = _extract_xhamster_page_data_full(
        html, target_type=target_type, is_shorts_list=is_shorts_list
    )
    return results or [], avatar_url, display_name, max_pages


def _is_xhamster_off_target(initial_url: str, final_url: str, target_type: Optional[str]) -> bool:
    if not initial_url or not final_url:
        return False
    fin = urllib.parse.urlparse(final_url)
    fin_path = fin.path.strip("/").lower()
    if not fin_path:
        return True
    norm_type = (target_type or "").strip().lower()
    if norm_type == "favorites":
        return not fin_path.startswith("my/favorites")
    if is_xhamster_shorts_list_url(initial_url) and not is_xhamster_shorts_list_url(final_url):
        return True
    parsed = parse_xhamster_target_from_url(final_url)
    if parsed is None:
        return True
    return False


async def scan_xhamster_list_pages(
    ctx: TaskHttpContext,
    initial_url: str,
    *,
    target_type: Optional[str] = None,
    pages_spec: Optional[str] = None,
    videos_spec: Optional[str] = None,
    catch_up: bool = False,
    skip_vkeys: Optional[Set[str]] = None,
    lookup_skipped: Optional[Callable[[List[str]], Awaitable[Set[str]]]] = None,
    delay_min: float = 0.5,
    delay_max: float = 1.5,
    page_concurrency: int = 1,
    timeout: float = 20.0,
    profile_username: Optional[str] = None,
    on_profile: Optional[Callable[[str, str], Awaitable[None]]] = None,
    on_canonical_target: Optional[Callable[[str, str], Awaitable[None]]] = None,
    on_subscribe_action: Optional[Callable[[SubscribeAction, str], Awaitable[None]]] = None,
    on_page: Optional[Callable[[List[Any]], Awaitable[None]]] = None,
    on_page_progress: Optional[Callable[[int, int, int], None]] = None,
    on_error: Optional[Callable[[str], None]] = None,
    include_bound_user: bool = True,
    include_shorts: bool = True,
    already_seen_vkeys: Optional[Set[str]] = None,
    first_pages: Optional[XhFirstPages] = None,
) -> List[Any]:
    """Scan xHamster list pages, returning ``List[ListedVideo]``."""
    from .list_scanner import ListedVideo, parse_page_specs, parse_page_video_specs

    is_shorts_list = is_xhamster_shorts_list_url(initial_url)
    if is_shorts_list:
        include_bound_user = False
        include_shorts = False

    specific_map = {} if catch_up else (parse_page_video_specs(videos_spec) or {})
    if catch_up:
        explicit_pages: Optional[List[int]] = None
    elif specific_map:
        explicit_pages = sorted(specific_map.keys())
    else:
        explicit_pages = parse_page_specs(pages_spec)

    is_natural = explicit_pages is None
    explicit_remaining = list(explicit_pages) if explicit_pages is not None else None
    next_natural_page = 1
    prefetch_size = max(1, int(page_concurrency))

    collected: List[ListedVideo] = []
    seen_all_vkeys: Set[str] = set()
    external_seen = set(already_seen_vkeys or ())
    skip_set = skip_vkeys if isinstance(skip_vkeys, (set, frozenset)) else frozenset(skip_vkeys or ())
    pages_scanned = 0
    end_reached = False
    profile_found = False
    canonical_notified = False
    subscribe_notified = False
    active_list_url = initial_url
    effective_target_type = target_type
    effective_profile_username = profile_username
    known_max_pages: Optional[int] = None
    bound_user_info: Optional[Tuple[str, str]] = None
    discovered_shorts_url: Optional[str] = None
    discovered_inline_shorts: List[Tuple[str, str, str, str, int]] = []
    any_page_succeeded = False
    consecutive_locked_only_pages = 0
    reported_pages = 0

    def _make_sub_progress() -> Optional[Callable[[int, int, int], None]]:
        if on_page_progress is None:
            return None
        page_offset = reported_pages
        found_offset = len(collected)

        def _sub_cb(sub_page: int, sub_page_total: int, sub_found: int) -> None:
            nonlocal reported_pages
            total_page = page_offset + sub_page
            if total_page > reported_pages:
                reported_pages = total_page
            on_page_progress(total_page, sub_page_total, found_offset + sub_found)

        return _sub_cb

    def report_error(page: int, reason: str) -> None:
        message = f"[xHamster 扫描] 列表第 {page} 页: {reason}"
        ctx._emit("WARNING", message)
        if on_error:
            on_error(message)

    async def _fetch_page(page_num: int):
        page_url = _build_xhamster_paged_url(active_list_url, effective_target_type, page_num)
        if page_num == 1 and first_pages is not None and not is_shorts_list:
            cached = first_pages.take(page_url)
            if cached is not None:
                ctx._emit("INFO", f"[xHamster 扫描] 复用自动识别时获取的列表首页: {page_url}")
                return page_num, page_url, cached, None
        ctx._emit("INFO", f"[xHamster 扫描] 正在扫描列表第 {page_num} 页: {page_url}")
        res, err = await ctx.fetch_with_pow(
            page_url,
            headers=_xh_headers(),
            timeout=max(5.0, float(timeout)),
            log_label=f"xHamster 列表第 {page_num} 页",
        )
        return page_num, page_url, res, err

    while not end_reached and not ctx.cancel_event.is_set():
        if explicit_remaining is not None:
            if not explicit_remaining:
                break
            batch_pages = explicit_remaining[:prefetch_size]
            explicit_remaining = explicit_remaining[prefetch_size:]
        else:
            if known_max_pages is not None and next_natural_page > known_max_pages:
                break
            batch_size = 1 if (catch_up and next_natural_page == 1) else prefetch_size
            if known_max_pages is not None:
                batch_size = min(batch_size, max(1, known_max_pages - next_natural_page + 1))
            batch_pages = list(range(next_natural_page, next_natural_page + batch_size))
            next_natural_page += len(batch_pages)

        if pages_scanned > 0 and delay_max > 0 and not ctx.cancel_event.is_set():
            try:
                await until_stopped(
                    asyncio.sleep(random.uniform(max(0.0, delay_min), max(delay_min, delay_max))),
                    ctx.cancel_event,
                )
            except StopRequested:
                break

        page_results = await asyncio.gather(*(_fetch_page(page_num) for page_num in batch_pages))
        batch_failed = False
        for idx in range(len(page_results)):
            if ctx.cancel_event.is_set():
                end_reached = True
                break
            current_page, page_url, res, err = page_results[idx]
            page_results[idx] = None
            pages_scanned += 1

            if res is None:
                if err != "操作已取消":
                    report_error(current_page, err or "获取失败")
                    batch_failed = True
                continue

            if res.status_code == 404 and current_page > 1 and is_natural:
                ctx._emit("INFO", f"[xHamster 扫描] 第 {current_page} 页返回 404，已到达末页。")
                end_reached = True
                break
            if res.status_code >= 400:
                report_error(current_page, f"HTTP {res.status_code}")
                batch_failed = True
                continue

            final = urllib.parse.urlparse(res.final_url)
            if "/login" in final.path.lower():
                report_error(current_page, "xHamster Cookie 未登录或已失效，请重新配置")
                batch_failed = True
                end_reached = True
                break
            if _is_xhamster_off_target(initial_url, res.final_url, effective_target_type):
                if current_page > 1 and is_natural:
                    ctx._emit("INFO", f"[xHamster 扫描] 第 {current_page} 页重定向至非目标页面 {res.final_url}，判定为末页。")
                    end_reached = True
                    break
                report_error(current_page, f"页面重定向至 {final.path or '/'}，目标可能已不存在或已变更")
                batch_failed = True
                if is_natural:
                    end_reached = True
                    break
                continue

            if not canonical_notified and (effective_target_type or "").lower() != "favorites":
                canonical = parse_xhamster_target_from_url(res.final_url)
                if canonical is not None and canonical[0] in {"creator", "pornstar", "users", "channel"}:
                    canonical_notified = True
                    canon_type, canon_user = canonical
                    req_type = (effective_target_type or "").strip().lower()
                    req_user = (effective_profile_username or "").strip()
                    user_changed = bool(
                        req_user and req_user != "_currentUser_" and canon_user.lower() != req_user.lower()
                    )
                    type_changed = bool(req_type and canon_type != req_type)
                    if user_changed or type_changed:
                        effective_target_type = canon_type
                        effective_profile_username = canon_user
                        active_list_url = (
                            build_xhamster_shorts_list_url(canon_user, canon_type, page=1)
                            if is_shorts_list
                            else build_xhamster_list_url(canon_user, canon_type, page=1)
                        )
                        if on_canonical_target is not None:
                            await on_canonical_target(canon_type, canon_user)

            selection = _ThumbSelection(specific_map[current_page], []) if specific_map else None
            if len(res.text) >= _OFFLOAD_HTML_THRESHOLD:
                parsed_page = await asyncio.to_thread(
                    _extract_xhamster_page_data_full, res.text, effective_target_type,
                    is_shorts_list=is_shorts_list, selection=selection,
                )
            else:
                parsed_page = _extract_xhamster_page_data_full(
                    res.text, effective_target_type, is_shorts_list=is_shorts_list, selection=selection,
                )
            (
                raw_items, avatar_url, display_name, max_pages, page_bound_user, subscribe_action,
                page_shorts_url, page_inline_shorts, skipped_locked,
            ) = parsed_page
            referer = res.final_url or page_url
            res = None
            if raw_items is None:
                report_error(current_page, "页面结构异常或未识别")
                batch_failed = True
                if is_natural and current_page == 1:
                    end_reached = True
                    break
                continue
            any_page_succeeded = True
            if bound_user_info is None and page_bound_user is not None:
                bound_user_info = page_bound_user
            if not is_shorts_list:
                if discovered_shorts_url is None and page_shorts_url:
                    discovered_shorts_url = page_shorts_url
                if not discovered_inline_shorts and page_inline_shorts:
                    discovered_inline_shorts = page_inline_shorts

            if max_pages is not None and (known_max_pages is None or max_pages < known_max_pages):
                known_max_pages = max_pages

            if on_profile and not profile_found and (avatar_url or display_name):
                profile_found = True
                await on_profile(avatar_url, display_name)

            if on_subscribe_action and not subscribe_notified and subscribe_action is not None:
                subscribe_notified = True
                await on_subscribe_action(subscribe_action, referer)

            if skipped_locked > 0:
                ctx._emit(
                    "INFO",
                    f"[xHamster 扫描] 第 {current_page} 页跳过 {skipped_locked} 个仅上传者可见/锁定视频。",
                )

            if not raw_items:
                if skipped_locked > 0:
                    if specific_map and selection is not None and any(index >= selection.total for index in specific_map[current_page]):
                        report_error(current_page, f"部分指定位置超出此页 {selection.total} 个视频")
                    consecutive_locked_only_pages += 1
                    if is_natural and (
                        (known_max_pages is not None and current_page >= known_max_pages)
                        or (known_max_pages is None and consecutive_locked_only_pages >= 3)
                    ):
                        end_reached = True
                        break
                    continue
                if is_natural and current_page == 1:
                    if is_shorts_list:
                        ctx._emit("INFO", "[xHamster 扫描] 短视频列表首页为空。")
                    elif (effective_target_type or "").lower() == "favorites":
                        ctx._emit("WARNING", "[xHamster 扫描] Favorites 首页为空，可能无收藏或 Cookie 无权访问。")
                    else:
                        ctx._emit("WARNING", "[xHamster 扫描] 列表首页未找到视频项。")
                if is_natural:
                    end_reached = True
                    break
                if specific_map:
                    report_error(current_page, "未找到指定的视频位置")
                continue

            consecutive_locked_only_pages = 0

            added_this_page = 0
            new_unique_on_page = 0
            total_on_page = selection.total if selection is not None else len(raw_items)
            if specific_map and any(index >= total_on_page for index in specific_map[current_page]):
                report_error(current_page, f"部分指定位置超出此页 {total_on_page} 个视频")
            page_videos: List[ListedVideo] = []
            known_on_page = await lookup_skipped([item[0] for item in raw_items]) if lookup_skipped else set()
            for idx, (vkey, url, title, published_at, duration_seconds) in enumerate(raw_items, start=1):
                if selection is not None:
                    idx = selection.slots[idx - 1]
                if vkey in seen_all_vkeys:
                    continue
                seen_all_vkeys.add(vkey)
                new_unique_on_page += 1
                if vkey in skip_set or vkey in external_seen or vkey in known_on_page:
                    continue
                page_videos.append(
                    ListedVideo(
                        viewkey=vkey,
                        url=url,
                        title=title,
                        page_num=current_page,
                        item_num=idx,
                        total_on_page=total_on_page,
                        published_at=published_at,
                        duration_seconds=duration_seconds,
                    )
                )
                added_this_page += 1

            if on_page and page_videos:
                await on_page(page_videos)
            collected.extend(page_videos)

            ctx._emit(
                "INFO",
                f"[xHamster 扫描] 第 {current_page} 页解析到 {total_on_page} 个视频，筛选后待处理 {added_this_page} 个。",
            )
            if current_page > reported_pages:
                reported_pages = current_page
            if on_page_progress:
                on_page_progress(current_page, total_on_page, len(collected))

            if is_natural and known_max_pages is not None and current_page >= known_max_pages:
                end_reached = True
                break

            if is_natural and current_page > 1 and new_unique_on_page == 0:
                ctx._emit("INFO", f"[xHamster 扫描] 第 {current_page} 页无新增唯一视频，结束扫描。")
                end_reached = True
                break

            if catch_up and (raw_items[-1][0] in skip_set or raw_items[-1][0] in known_on_page) and not batch_failed:
                ctx._emit("INFO", f"[xHamster 扫描] 第 {current_page} 页已衔接已知视频，结束补扫。")
                end_reached = True
                break

        res = None
        page_results.clear()
        if is_natural and batch_failed:
            break

    # Union-scan linked /users/{bound_slug}/videos for creator targets during natural full/catch-up scans
    # so uploads missing the creator tag are never missed while staying under one target/folder.
    if (
        include_bound_user
        and is_natural
        and any_page_succeeded
        and (effective_target_type or "").strip().lower() == "creator"
        and bound_user_info is not None
        and not ctx.cancel_event.is_set()
    ):
        bound_slug, bound_url = bound_user_info
        ctx._emit(
            "INFO",
            f"[xHamster 扫描] 检测到创作者绑定上传号 {bound_slug}，补扫其用户视频页以合并遗漏视频: {bound_url}",
        )
        extra_videos = await scan_xhamster_list_pages(
            ctx,
            bound_url,
            target_type="users",
            catch_up=catch_up,
            skip_vkeys=skip_set,
            lookup_skipped=lookup_skipped,
            delay_min=delay_min,
            delay_max=delay_max,
            page_concurrency=page_concurrency,
            timeout=timeout,
            profile_username=bound_slug,
            on_page=on_page,
            on_page_progress=_make_sub_progress(),
            on_error=on_error,
            include_bound_user=False,
            include_shorts=include_shorts,
            already_seen_vkeys=seen_all_vkeys | external_seen,
        )
        seen_all_vkeys.update(lv.viewkey for lv in extra_videos)
        collected.extend(extra_videos)
        ctx._emit(
            "INFO",
            f"[xHamster 扫描] 绑定上传号 {bound_slug} 补扫完成，补充 {len(extra_videos)} 个不重复视频。",
        )
    elif (
        include_bound_user
        and is_natural
        and any_page_succeeded
        and (effective_target_type or "").strip().lower() in {"user", "users"}
        and not ctx.cancel_event.is_set()
    ):
        parsed_active = parse_xhamster_target_from_url(active_list_url)
        user_slug = (
            effective_profile_username
            if effective_profile_username and effective_profile_username != "_currentUser_"
            else (parsed_active[1] if parsed_active and parsed_active[0] == "users" else "")
        )
        linked_creator = (
            await resolve_xhamster_linked_creator(ctx, user_slug, timeout=timeout)
            if user_slug
            else None
        )
        if linked_creator is not None:
            c_type, c_slug, c_url = linked_creator
            ctx._emit(
                "INFO",
                f"[xHamster 扫描] 检测到用户 {user_slug} 绑定创作者主页 {c_slug} ({c_type})，补扫创作者视频页以合并合拍及关联视频: {c_url}",
            )
            extra_videos = await scan_xhamster_list_pages(
                ctx,
                c_url,
                target_type=c_type,
                catch_up=catch_up,
                skip_vkeys=skip_set,
                lookup_skipped=lookup_skipped,
                delay_min=delay_min,
                delay_max=delay_max,
                page_concurrency=page_concurrency,
                timeout=timeout,
                profile_username=c_slug,
                on_page=on_page,
                on_page_progress=_make_sub_progress(),
                on_error=on_error,
                include_bound_user=False,
                include_shorts=include_shorts and not discovered_shorts_url and not discovered_inline_shorts,
                already_seen_vkeys=seen_all_vkeys | external_seen,
            )
            seen_all_vkeys.update(lv.viewkey for lv in extra_videos)
            collected.extend(extra_videos)
            ctx._emit(
                "INFO",
                f"[xHamster 扫描] 关联创作者主页 {c_slug} 补扫完成，补充 {len(extra_videos)} 个不重复视频。",
            )

    # Union-scan the target's /shorts listing during natural scans when momentsListComponent is present.
    if (
        include_shorts
        and is_natural
        and any_page_succeeded
        and not is_shorts_list
        and (effective_target_type or "").strip().lower() != "favorites"
        and not ctx.cancel_event.is_set()
    ):
        if discovered_shorts_url:
            ctx._emit(
                "INFO",
                f"[xHamster 扫描] 检测到目标包含短视频列表，补充扫描 Shorts: {discovered_shorts_url}",
            )
            extra_shorts = await scan_xhamster_list_pages(
                ctx,
                discovered_shorts_url,
                target_type=effective_target_type,
                catch_up=catch_up,
                skip_vkeys=skip_set,
                lookup_skipped=lookup_skipped,
                delay_min=delay_min,
                delay_max=delay_max,
                page_concurrency=page_concurrency,
                timeout=timeout,
                profile_username=effective_profile_username,
                on_page=on_page,
                on_page_progress=_make_sub_progress(),
                on_error=on_error,
                include_bound_user=False,
                include_shorts=False,
                already_seen_vkeys=seen_all_vkeys | external_seen,
            )
            seen_all_vkeys.update(lv.viewkey for lv in extra_shorts)
            collected.extend(extra_shorts)
            ctx._emit(
                "INFO",
                f"[xHamster 扫描] Shorts 补扫完成，补充 {len(extra_shorts)} 个待处理短视频。",
            )
        elif discovered_inline_shorts:
            known_inline = (
                await lookup_skipped([item[0] for item in discovered_inline_shorts]) if lookup_skipped else set()
            )
            inline_videos: List[ListedVideo] = []
            total_inline = len(discovered_inline_shorts)
            for idx, (vkey, url, title, published_at, duration_seconds) in enumerate(discovered_inline_shorts, start=1):
                if vkey in seen_all_vkeys or vkey in external_seen:
                    continue
                seen_all_vkeys.add(vkey)
                if vkey in skip_set or vkey in known_inline:
                    continue
                inline_videos.append(
                    ListedVideo(
                        viewkey=vkey,
                        url=url,
                        title=title,
                        page_num=1,
                        item_num=idx,
                        total_on_page=total_inline,
                        published_at=published_at,
                        duration_seconds=duration_seconds,
                    )
                )
            if inline_videos:
                if on_page:
                    await on_page(inline_videos)
                collected.extend(inline_videos)
                if on_page_progress:
                    on_page_progress(max(1, reported_pages), total_inline, len(collected))
                ctx._emit(
                    "INFO",
                    f"[xHamster 扫描] 从页面 Shorts 区块补充 {len(inline_videos)} 个待处理短视频。",
                )

    return collected


# ---------------------------------------------------------------------------
# HLS Master Playlist Parsing & Video Detail Resolution
# ---------------------------------------------------------------------------
@dataclass(frozen=True)
class HlsVariant:
    url: str
    height: int
    quality: str
    bandwidth: int = 0
    codecs: str = ""
    audio_url: str = ""

    @property
    def has_separate_audio(self) -> bool:
        return bool(self.audio_url)


def _hls_attributes(line: str) -> Dict[str, str]:
    return {key: quoted or unquoted.strip() for key, quoted, unquoted in _HLS_ATTRIBUTE_RE.findall(line)}


def parse_hls_master_variants(m3u8_text: str, base_url: str) -> List[HlsVariant]:
    """Parse an HLS master playlist into sorted ``HlsVariant`` entries."""
    if not m3u8_text or "#EXT-X-STREAM-INF" not in m3u8_text:
        return []
    lines = [line.strip() for line in m3u8_text.splitlines() if line.strip()]
    audio_groups: Dict[str, str] = {}
    for line in lines:
        if not line.startswith("#EXT-X-MEDIA:"):
            continue
        attrs = _hls_attributes(line.partition(":")[2])
        group, uri = attrs.get("GROUP-ID"), attrs.get("URI")
        if attrs.get("TYPE") == "AUDIO" and group and uri and (group not in audio_groups or attrs.get("DEFAULT") == "YES"):
            audio_groups[group] = urllib.parse.urljoin(base_url, uri)
    variants: List[HlsVariant] = []
    idx = 0
    while idx < len(lines):
        line = lines[idx]
        if line.startswith("#EXT-X-STREAM-INF:"):
            attrs = line[len("#EXT-X-STREAM-INF:") :]
            height = 0
            m_res = _XH_RESOLUTION_RE.search(attrs)
            if m_res:
                height = int(m_res.group(2))
            bw = 0
            m_bw = _XH_BANDWIDTH_RE.search(attrs)
            if m_bw:
                bw = int(m_bw.group(1))
            codecs = ""
            m_c = _XH_CODECS_RE.search(attrs)
            if m_c:
                codecs = m_c.group(1).strip()

            uri = ""
            j = idx + 1
            while j < len(lines):
                if not lines[j].startswith("#"):
                    uri = lines[j]
                    break
                j += 1
            if uri:
                if height <= 0:
                    m_q = _XH_QUALITY_IN_URI_RE.search(uri)
                    if m_q:
                        height = int(m_q.group(1))
                full_uri = urllib.parse.urljoin(base_url, uri)
                variants.append(
                    HlsVariant(
                        url=full_uri,
                        height=height,
                        quality=f"{height}p" if height > 0 else "",
                        bandwidth=bw,
                        codecs=codecs,
                        audio_url=audio_groups.get(_hls_attributes(attrs).get("AUDIO", ""), ""),
                    )
                )
            idx = j + 1
            continue
        idx += 1
    variants.sort(key=lambda v: (v.height, v.bandwidth), reverse=True)
    return variants


def _extract_standard_mp4_options(sources: Dict[str, Any]) -> List[Dict[str, Any]]:
    standard = sources.get("standard")
    if not isinstance(standard, dict):
        return []
    raw_h264 = standard.get("h264")
    if not isinstance(raw_h264, list):
        return []
    options: List[Dict[str, Any]] = []
    for entry in raw_h264:
        if not isinstance(entry, dict):
            continue
        url = str(entry.get("url") or "").strip()
        if not _is_http_url(url) or ".m3u8" in url.lower():
            continue
        q_raw = str(entry.get("quality") or "").strip()
        if q_raw.lower() == "auto":
            continue
        m_num = re.search(r"(\d{3,4})", q_raw)
        if not m_num:
            try:
                m_num = _XH_QUALITY_IN_URI_RE.search(urllib.parse.urlsplit(url).path)
            except ValueError:
                continue
        quality_str = f"{m_num.group(1)}p" if m_num else q_raw
        raw_fallback = str(entry.get("fallback") or "").strip()
        fallback_url = raw_fallback if (_is_http_url(raw_fallback) and ".m3u8" not in raw_fallback.lower()) else ""
        options.append(
            {
                "videoUrl": url,
                "fallbackUrl": fallback_url,
                "quality": quality_str,
                "format": "mp4",
            }
        )
    return options


def _extract_hls_master_candidates(sources: Dict[str, Any], preferred_codec: str = "h264") -> List[Tuple[str, str]]:
    """Return ordered list of ``(codec, master_m3u8_url)`` according to ``preferred_codec``."""
    hls = sources.get("hls") if isinstance(sources.get("hls"), dict) else {}
    standard = sources.get("standard") if isinstance(sources.get("standard"), dict) else {}

    def _collect_codec(codec: str) -> List[Tuple[str, str]]:
        urls: List[Tuple[str, str]] = []
        seen: Set[str] = set()

        def _add(u: Any) -> None:
            s = str(u or "").strip()
            if _is_http_url(s) and ".m3u8" in s.lower() and s not in seen:
                seen.add(s)
                urls.append((codec, s))

        entry = hls.get(codec)
        if isinstance(entry, dict):
            _add(entry.get("url"))
            _add(entry.get("fallback"))
        elif isinstance(entry, str):
            _add(entry)

        std_list = standard.get(codec)
        if isinstance(std_list, list):
            for item in std_list:
                if isinstance(item, dict):
                    _add(item.get("url"))
                    _add(item.get("fallback"))
        return urls

    pref = "av1" if str(preferred_codec or "").strip().lower() == "av1" else "h264"
    order = ("av1", "h264") if pref == "av1" else ("h264", "av1")
    result: List[Tuple[str, str]] = []
    for codec in order:
        result.extend(_collect_codec(codec))
    return result


def _extract_xhamster_uploader(video_model: Dict[str, Any], uploader_hint: Optional[Tuple[str, str]]) -> Tuple[str, str]:
    if uploader_hint and uploader_hint[0]:
        return uploader_hint

    # Prefer the public landing profile (creator / pornstar / channel) over the internal uploading user account.
    landing_user_fallback: Optional[Tuple[str, str]] = None
    landing = video_model.get("landing")
    if isinstance(landing, dict):
        parsed_landing = parse_xhamster_target_from_url(
            str(landing.get("link") or landing.get("pageURL") or landing.get("url") or "")
        )
        if parsed_landing:
            if parsed_landing[0] in {"creator", "pornstar", "channel"}:
                return parsed_landing[1], parsed_landing[0]
            landing_user_fallback = (parsed_landing[1], parsed_landing[0])

    channel_model = video_model.get("channelModel")
    if isinstance(channel_model, dict):
        parsed_ch = parse_xhamster_target_from_url(
            str(channel_model.get("channelURL") or channel_model.get("pageURL") or channel_model.get("url") or "")
        )
        if parsed_ch:
            return parsed_ch[1], parsed_ch[0]

    if landing_user_fallback is not None:
        return landing_user_fallback

    for key in ("creator", "pornstar", "author"):
        node = video_model.get(key)
        if isinstance(node, dict):
            parsed = parse_xhamster_target_from_url(str(node.get("pageURL") or node.get("url") or ""))
            if parsed:
                return parsed[1], parsed[0]
            name = str(node.get("name") or "").strip()
            if name:
                return name, "creator"
    channels = video_model.get("channels")
    if isinstance(channels, list) and channels and isinstance(channels[0], dict):
        parsed = parse_xhamster_target_from_url(str(channels[0].get("pageURL") or ""))
        if parsed:
            return parsed[1], parsed[0]
    return "", "creator"


def _extract_xhamster_uploader_profile(video_model: Dict[str, Any]) -> Tuple[str, str]:
    """Return ``(display_name, avatar_url)`` for a video's primary uploader/creator/channel."""
    if not isinstance(video_model, dict):
        return "", ""

    def _pick(node: Any) -> Tuple[str, str]:
        if not isinstance(node, dict):
            return "", ""
        name = ""
        for k in ("name", "channelName", "displayName", "title"):
            val = str(node.get(k) or "").strip()
            if val:
                name = html_lib.unescape(val)
                break
        avatar = ""
        for k in (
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
        ):
            cand = _normalize_thumb_url(node.get(k))
            if cand:
                avatar = cand
                break
        return name, avatar

    best_name = ""
    best_avatar = ""

    def _merge(node: Any) -> bool:
        nonlocal best_name, best_avatar
        name, avatar = _pick(node)
        if name and not best_name:
            best_name = name
        if avatar and not best_avatar:
            best_avatar = avatar
        return bool(best_name and best_avatar)

    landing = video_model.get("landing")
    landing_user_meta: Tuple[str, str] = ("", "")
    if isinstance(landing, dict):
        parsed_landing = parse_xhamster_target_from_url(
            str(landing.get("link") or landing.get("pageURL") or landing.get("url") or "")
        )
        name, avatar = _pick(landing)
        if parsed_landing and parsed_landing[0] in {"creator", "pornstar", "channel"}:
            best_name, best_avatar = name, avatar
            if best_name and best_avatar:
                return best_name, best_avatar
        else:
            landing_user_meta = (name, avatar)

    if _merge(video_model.get("channelModel")):
        return best_name, best_avatar

    if landing_user_meta[0] and not best_name:
        best_name = landing_user_meta[0]
    if landing_user_meta[1] and not best_avatar:
        best_avatar = landing_user_meta[1]
    if best_name and best_avatar:
        return best_name, best_avatar

    for key in ("creator", "pornstar", "author"):
        if _merge(video_model.get(key)):
            return best_name, best_avatar

    channels = video_model.get("channels")
    if isinstance(channels, list) and channels:
        _merge(channels[0])

    return best_name, best_avatar


async def fetch_xhamster_video_detail(
    ctx: TaskHttpContext,
    page_url: str,
    *,
    preferred_qualities: Optional[Set[str]] = None,
    include_keywords: Optional[Set[str]] = None,
    exclude_keywords: Optional[Set[str]] = None,
    uploader_hint: Optional[Tuple[str, str]] = None,
    include_mp4_sources: bool = False,
    preferred_codec: str = "h264",
    page_num: int = 0,
    item_num: int = 0,
    timeout: Optional[float] = None,
) -> Any:
    """Fetch and resolve an xHamster video detail page into a ``VideoDetail``."""
    from .video import MediaSource, VideoDetail, _matches_keywords, select_best_mp4_option

    vkey = extract_xhamster_viewkey(page_url) or ""
    req_timeout = max(5.0, float(timeout or 15.0))

    res, err = await ctx.fetch_with_pow(
        page_url,
        headers=_xh_headers(),
        timeout=req_timeout,
        log_label=f"xHamster 详情页 {vkey or page_url}",
    )
    if res is None:
        return VideoDetail(
            viewkey=vkey,
            title=f"解析失败_{vkey}",
            page_url=page_url,
            referer_url=page_url,
            page_num=page_num,
            item_num=item_num,
            error=err or "页面获取失败",
        )
    if res.status_code == 404:
        return VideoDetail(
            viewkey=vkey,
            title=f"解析失败_{vkey}",
            page_url=page_url,
            referer_url=res.final_url,
            page_num=page_num,
            item_num=item_num,
            error="404 无效/已删除视频",
        )
    if res.status_code == 423:
        return VideoDetail(
            viewkey=vkey,
            title=f"仅上传者可见_{vkey}" if vkey else "仅上传者可见视频",
            page_url=page_url,
            referer_url=res.final_url,
            page_num=page_num,
            item_num=item_num,
            error="仅上传者可见 (HTTP 423)",
            filtered_out=True,
        )
    if res.status_code >= 400:
        return VideoDetail(
            viewkey=vkey,
            title=f"解析失败_{vkey}",
            page_url=page_url,
            referer_url=res.final_url,
            page_num=page_num,
            item_num=item_num,
            error=f"详情页返回 HTTP {res.status_code}",
        )

    final_url = res.final_url or page_url
    if len(res.text) >= _OFFLOAD_HTML_THRESHOLD:
        initials = await asyncio.to_thread(extract_xhamster_initials, res.text)
    else:
        initials = extract_xhamster_initials(res.text)

    if not initials:
        return VideoDetail(
            viewkey=vkey,
            title=f"解析失败_{vkey}",
            page_url=page_url,
            referer_url=final_url,
            page_num=page_num,
            item_num=item_num,
            error="未在页面中找到 xHamster 播放数据",
        )

    effective_qualities = preferred_qualities

    video_model = initials.get("videoModel") if isinstance(initials.get("videoModel"), dict) else {}
    layout_page = initials.get("layoutPage") if isinstance(initials.get("layoutPage"), dict) else {}
    moment_props = layout_page.get("momentProps") if isinstance(layout_page.get("momentProps"), dict) else {}
    meta_model = video_model if video_model else moment_props

    xplayer2 = initials.get("xplayerSettings2") if isinstance(initials.get("xplayerSettings2"), dict) else None
    if xplayer2 and isinstance(xplayer2.get("sources"), dict):
        xplayer = xplayer2
    else:
        xplayer = initials.get("xplayerSettings") if isinstance(initials.get("xplayerSettings"), dict) else {}

    if not vkey:
        vkey = (
            str(meta_model.get("idHashSlug") or "").strip()
            or extract_xhamster_viewkey(str(meta_model.get("pageURL") or ""))
            or extract_xhamster_viewkey(final_url)
            or ""
        )
        if not vkey and meta_model.get("id"):
            vkey = f"xh_{meta_model['id']}"

    raw_title = str(meta_model.get("title") or "").strip()
    title = html_lib.unescape(raw_title) if raw_title else f"未知标题_{vkey or os.path.basename(final_url)}"
    published_at = _timestamp_to_ymd(meta_model.get("created"))
    raw_dur = meta_model.get("duration") if meta_model.get("duration") is not None else xplayer.get("duration")
    duration_seconds = max(0, int(raw_dur)) if isinstance(raw_dur, (int, float)) and not isinstance(raw_dur, bool) else 0
    uploader_name, uploader_type = _extract_xhamster_uploader(meta_model, uploader_hint)
    uploader_display_name, uploader_avatar_url = _extract_xhamster_uploader_profile(meta_model)
    subscribe_action = extract_xhamster_subscribe_action(initials)

    kw_reason = _matches_keywords(title, include_keywords, exclude_keywords)
    if kw_reason:
        return VideoDetail(
            viewkey=vkey,
            title=title,
            page_url=page_url,
            referer_url=final_url,
            uploader_username=uploader_name,
            uploader_type=uploader_type,
            uploader_display_name=uploader_display_name,
            uploader_avatar_url=uploader_avatar_url,
            page_num=page_num,
            item_num=item_num,
            error=kw_reason,
            filtered_out=True,
            published_at=published_at,
            duration_seconds=duration_seconds,
            subscribe_action=subscribe_action,
        )

    raw_sources = xplayer.get("sources") if isinstance(xplayer.get("sources"), dict) else {}
    if not _has_any_raw_source_url(raw_sources) and isinstance(moment_props.get("sources"), dict):
        raw_sources = moment_props.get("sources") or {}
    raw_rev = initials.get("xplayerRev")
    had_raw_sources = _has_any_raw_source_url(raw_sources)
    pref_codec = "av1" if str(preferred_codec or "").strip().lower() == "av1" else "h264"

    active_cfg = _ACTIVE_XH_V2_CONFIG
    rev_map = decode_xhamster_rev(raw_rev, v2_config=active_cfg)
    sources = decode_xhamster_sources(raw_sources, rev_map=rev_map, v2_config=active_cfg) if raw_sources else {}
    mp4_options = _extract_standard_mp4_options(sources)
    hls_candidates = _extract_hls_master_candidates(sources, preferred_codec=pref_codec)

    if had_raw_sources and not hls_candidates and not mp4_options:
        refreshed_cfg = await _refresh_xhamster_v2_config_from_html(ctx, res.text, final_url, req_timeout)
        if refreshed_cfg is not None and refreshed_cfg != active_cfg:
            rev_map = decode_xhamster_rev(raw_rev, v2_config=refreshed_cfg)
            sources = decode_xhamster_sources(raw_sources, rev_map=rev_map, v2_config=refreshed_cfg)
            mp4_options = _extract_standard_mp4_options(sources)
            hls_candidates = _extract_hls_master_candidates(sources, preferred_codec=pref_codec)

    if not hls_candidates and not mp4_options and isinstance(moment_props.get("sources"), dict) and moment_props.get("sources") is not raw_sources:
        fallback_sources = decode_xhamster_sources(moment_props.get("sources") or {}, rev_map=rev_map, v2_config=_ACTIVE_XH_V2_CONFIG)
        mp4_options = _extract_standard_mp4_options(fallback_sources)
        hls_candidates = _extract_hls_master_candidates(fallback_sources, preferred_codec=pref_codec)

    mp4_sources_tuple: Tuple[MediaSource, ...] = ()
    if include_mp4_sources and mp4_options:
        def _opt_height(opt: Dict[str, Any]) -> int:
            m = re.search(r"\d{1,4}", str(opt.get("quality") or ""))
            return int(m.group(0)) if m else 0

        mp4_sources_tuple = tuple(
            MediaSource(opt["videoUrl"], opt["quality"])
            for opt in sorted(mp4_options, key=_opt_height, reverse=True)
        )

    decode_failed = had_raw_sources and not hls_candidates and not mp4_options
    del res, initials, video_model, layout_page, moment_props, meta_model, xplayer, xplayer2, raw_sources, raw_rev, rev_map, sources

    selected_variant: Optional[HlsVariant] = None
    selected_master_url = ""
    fallback_muxed: Optional[Tuple[HlsVariant, str]] = None
    fallback_separate: Optional[Tuple[HlsVariant, str]] = None
    had_any_variants = False
    hls_sources_tuple: Tuple[MediaSource, ...] = ()

    for codec, master_url in hls_candidates:
        if ctx.cancel_event.is_set():
            return VideoDetail(viewkey=vkey, title=title, page_url=page_url, referer_url=final_url, error="操作已取消")
        m_res, _ = await ctx.fetch_with_pow(
            master_url,
            headers=_xh_headers(final_url),
            timeout=req_timeout,
            max_retries=2,
            log_label=f"xHamster HLS 清单 {vkey} ({codec})",
        )
        if m_res is None or m_res.status_code >= 400 or "#EXTM3U" not in (m_res.text or ""):
            continue
        effective_master_url = m_res.final_url or master_url
        variants = parse_hls_master_variants(m_res.text, effective_master_url)
        if not variants:
            continue
        had_any_variants = True
        if include_mp4_sources and not hls_sources_tuple:
            deduped_hls: Dict[str, MediaSource] = {}
            for variant in variants:
                q_label = variant.quality or f"{variant.height}p" if variant.height > 0 else "auto"
                deduped_hls.setdefault(q_label, MediaSource(variant.url, q_label, variant.audio_url, variant.bandwidth))
            hls_sources_tuple = tuple(deduped_hls.values())
        usable = variants
        if effective_qualities:
            filtered = [v for v in variants if str(v.height) in effective_qualities]
            if not filtered:
                # Keep checking other codec only if current codec lacks requested height
                continue
            usable = filtered
        candidate = usable[0]
        if include_mp4_sources or not candidate.has_separate_audio:
            selected_variant = candidate
            selected_master_url = effective_master_url
            break
        # Playback asks for the source list and supports independent audio. The downloader
        # needs a multiplexed source at the same height, or a progressive MP4 fallback.
        height = candidate.height
        same_muxed = next((v for v in usable if v.height == height and not v.has_separate_audio), None)
        if same_muxed is not None:
            selected_variant = same_muxed
            selected_master_url = effective_master_url
            break
        if height > 0:
            direct, _, _ = select_best_mp4_option(mp4_options, {str(height)})
            if direct:
                selected_variant = None
                fallback_muxed = None
                fallback_separate = None
                effective_qualities = {str(height)}
                break
        lower_muxed = next((v for v in usable if not v.has_separate_audio), None)
        if lower_muxed is not None and (fallback_muxed is None or lower_muxed.height > fallback_muxed[0].height):
            fallback_muxed = (lower_muxed, effective_master_url)
        if fallback_separate is None:
            fallback_separate = (candidate, effective_master_url)

    if selected_variant is None and (fallback_muxed is not None or fallback_separate is not None):
        mp4_url, mp4_quality, mp4_err = (
            select_best_mp4_option(mp4_options, effective_qualities) if mp4_options else (None, None, None)
        )
        mp4_height = int(re.sub(r"\D+", "", str(mp4_quality or "")) or 0) if (mp4_url and not mp4_err) else 0
        if fallback_muxed is not None:
            if not (mp4_url and not mp4_err and mp4_height > fallback_muxed[0].height):
                selected_variant, selected_master_url = fallback_muxed
        elif not (mp4_url and not mp4_err):
            selected_variant, selected_master_url = fallback_separate

    if selected_variant is not None:
        return VideoDetail(
            viewkey=vkey,
            title=title,
            page_url=page_url,
            referer_url=final_url,
            download_url=selected_master_url if selected_variant.has_separate_audio else selected_variant.url,
            quality=selected_variant.quality,
            video_format="hls",
            uploader_username=uploader_name,
            uploader_type=uploader_type,
            uploader_display_name=uploader_display_name,
            uploader_avatar_url=uploader_avatar_url,
            page_num=page_num,
            item_num=item_num,
            mp4_sources=mp4_sources_tuple,
            hls_sources=hls_sources_tuple,
            published_at=published_at,
            duration_seconds=duration_seconds,
            subscribe_action=subscribe_action,
        )

    # Try MP4 even when the HLS master had no variant at the requested height.
    sel_err = None
    if mp4_options:
        dl_url, quality, sel_err = select_best_mp4_option(mp4_options, effective_qualities)
        if dl_url and not sel_err:
            return VideoDetail(
                viewkey=vkey,
                title=title,
                page_url=page_url,
                referer_url=final_url,
                download_url=dl_url,
                quality=quality or "",
                video_format="mp4",
                uploader_username=uploader_name,
                uploader_type=uploader_type,
                uploader_display_name=uploader_display_name,
                uploader_avatar_url=uploader_avatar_url,
                page_num=page_num,
                item_num=item_num,
                mp4_sources=mp4_sources_tuple,
                hls_sources=hls_sources_tuple,
                published_at=published_at,
                duration_seconds=duration_seconds,
                subscribe_action=subscribe_action,
            )
    filtered_out = bool(effective_qualities and (had_any_variants or mp4_options))
    if filtered_out and not sel_err:
        q_str = ",".join(sorted(effective_qualities or (), key=lambda x: int(x) if x.isdigit() else 0, reverse=True))
        sel_err = f"无偏好画质 ({q_str}p)"
    return VideoDetail(
        viewkey=vkey,
        title=title,
        page_url=page_url,
        referer_url=final_url,
        uploader_username=uploader_name,
        uploader_type=uploader_type,
        uploader_display_name=uploader_display_name,
        uploader_avatar_url=uploader_avatar_url,
        page_num=page_num,
        item_num=item_num,
        error=sel_err or ("xHamster 播放地址解密失败（站点加密方式可能已更新）" if decode_failed else "无可用 HLS/MP4 媒体源"),
        filtered_out=filtered_out,
        mp4_sources=mp4_sources_tuple,
        hls_sources=hls_sources_tuple,
        published_at=published_at,
        duration_seconds=duration_seconds,
        subscribe_action=subscribe_action,
    )


# ---------------------------------------------------------------------------
# Cookie Validation & Subscriptions Import
# ---------------------------------------------------------------------------
async def check_xhamster_cookie_valid(
    cookie_str: str,
    proxy_url: Optional[str] = None,
    timeout: float = 20.0,
) -> Tuple[bool, str, str]:
    """Validate xHamster Cookie via ``/my/favorites/videos``. Returns ``(valid, message, username)``."""
    from ..services.cookie import format_cookie_valid_message

    cookies = parse_cookie_string(cookie_str)
    if not cookies:
        return False, "未配置 Cookie", ""

    try:
        async with TaskHttpContext(
            site="xhamster",
            cookie_str=cookie_str,
            proxy_url=proxy_url,
            concurrency=1,
            timeout=timeout,
            max_retries=1,
            retry_delay_base=1.0,
            retry_delay_max=4.0,
        ) as ctx:
            res, err = await ctx.fetch_with_pow(
                f"{XH_ORIGIN}/my/favorites/videos",
                headers=_xh_headers(),
                timeout=timeout,
                max_retries=1,
                log_label="Cookie 校验",
            )
            if res is None:
                return False, f"Cookie 校验失败: {err or '请求失败'}", ""
            if res.status_code >= 400:
                return False, f"校验请求返回 HTTP {res.status_code}", ""
            if "/login" in (res.final_url or "").lower():
                return False, "Cookie 已失效（重定向到登录页）", ""
            initials = extract_xhamster_initials(res.text)
            if not initials:
                return False, "无法解析页面登录态", ""
            user_id = initials.get("userId")
            profile = initials.get("profile") if isinstance(initials.get("profile"), dict) else {}
            username = str(profile.get("name") or initials.get("userName") or "").strip()
            if (isinstance(user_id, int) and user_id > 0) or username:
                return True, format_cookie_valid_message(username), username
            return False, "Cookie 未登录或已失效", ""
    except Exception as err:
        return False, f"Cookie 校验失败: {err}", ""


@dataclass
class XHamsterSubscriptionItem:
    target_type: str
    username: str
    display_name: str
    avatar_url: str
    bound_username: str = ""
    bound_display_name: str = ""


async def fetch_xhamster_subscriptions_detailed(
    ctx: TaskHttpContext,
    timeout: float = 20.0,
) -> List[XHamsterSubscriptionItem]:
    """Fetch logged-in xHamster subscriptions with creator-bound uploader aliases attached."""
    results: SubscriptionList[XHamsterSubscriptionItem] = SubscriptionList()
    warnings: List[str] = []
    successful_sections = 0
    seen: Set[Tuple[str, str]] = set()
    uid_to_creator_idx: Dict[int, int] = {}
    slug_to_creator_idx: Dict[str, int] = {}
    req_timeout = max(5.0, float(timeout))
    subs_headers = {**_xh_headers(), "Cache-Control": "no-cache", "Pragma": "no-cache"}

    async def _page(section: str, label: str, number: int) -> Optional[Dict[str, Any]]:
        nonlocal successful_sections
        base = f"{XH_ORIGIN}/my/subscriptions/{section}"
        if ctx.cancel_event.is_set():
            warnings.append(f"{label}订阅获取已取消")
            return None
        try:
            res, _ = await ctx.fetch_with_pow(
                base if number == 1 else f"{base}/{number}",
                headers=subs_headers, timeout=req_timeout, log_label=f"xHamster {label}订阅第 {number} 页",
            )
        except OSError:
            warnings.append(f"{label}订阅第 {number} 页连接中断或超时")
            return None
        final_url = res.final_url or "" if res is not None else ""
        final_low = final_url.lower()
        if res is None or res.status_code >= 400 or "/login" in final_low:
            warnings.append(f"{label}订阅第 {number} 页获取失败")
            return None
        final_path = urllib.parse.urlparse(final_url).path.rstrip("/").lower()
        initials = extract_xhamster_initials(res.text) or {}
        if f"/my/subscriptions/{section}" not in final_path:
            # xHamster redirects an empty subscriptions tab (e.g. 0 channels) back to /my/subscriptions.
            empty_state = initials.get("subscriptionsEmptyStateComponent")
            is_logged_out = isinstance(empty_state, dict) and empty_state.get("isAuth") is False
            if final_path == "/my/subscriptions" and not is_logged_out and (
                initials.get("userId")
                or isinstance(initials.get("profile"), dict)
                or (isinstance(empty_state, dict) and empty_state.get("isAuth") is True)
                or isinstance(initials.get("subscriptionsPageComponent"), dict)
            ):
                if number == 1:
                    successful_sections += 1
                return {}
            warnings.append(f"{label}订阅第 {number} 页获取失败")
            return None
        layout = initials.get("layoutPage") or {}
        channel_section = initials.get("channelsSectionComponent") or {}
        if section == "users":
            users_col = initials.get("subscriptionsUsersCollection")
            valid = (
                isinstance(users_col, list)
                or users_col == {}
                or isinstance(initials.get("subscriptionsUsersPaging"), dict)
            )
        else:
            sec_items = layout.get(section) if isinstance(layout, dict) else None
            valid = isinstance(sec_items, list) or sec_items == {}
            if not valid and section == "channels" and isinstance(channel_section, dict):
                ch_items = channel_section.get("channels")
                valid = isinstance(ch_items, list) or ch_items == {}
        if not valid:
            warnings.append(f"{label}订阅第 {number} 页结构异常")
            return None
        if number == 1:
            successful_sections += 1
        return initials

    def _add_item(
        utype: str,
        slug: str,
        display_name: str,
        avatar_url: str,
        *,
        bound_username: str = "",
        bound_display_name: str = "",
    ) -> Optional[int]:
        clean_slug = (slug or "").strip()
        if not clean_slug:
            return None
        key = (utype, clean_slug.lower())
        if key in seen:
            return None
        seen.add(key)
        results.append(
            XHamsterSubscriptionItem(
                target_type=utype,
                username=clean_slug,
                display_name=html_lib.unescape(display_name.strip()) or clean_slug,
                avatar_url=avatar_url,
                bound_username=bound_username.strip(),
                bound_display_name=html_lib.unescape(bound_display_name.strip()) if bound_display_name.strip() else "",
            )
        )
        return len(results) - 1

    # 1. Pornstars & Creators (/my/subscriptions/pornstars)
    for page_num in range(1, 21):
        initials = await _page("pornstars", "创作者", page_num)
        if initials is None:
            break
        layout = initials.get("layoutPage") if isinstance(initials.get("layoutPage"), dict) else {}
        entries = layout.get("pornstars") if isinstance(layout.get("pornstars"), list) else []
        if not entries:
            break
        found_subscribed = 0
        for item in entries:
            if not isinstance(item, dict):
                continue
            sub_model = item.get("subscriptionModel")
            if not (isinstance(sub_model, dict) and sub_model.get("subscribed") is True):
                continue
            found_subscribed += 1
            page_url = str(item.get("pageURL") or "").strip()
            parsed = parse_xhamster_target_from_url(page_url)
            if parsed and parsed[0] in {"creator", "pornstar"}:
                utype, slug = parsed
            else:
                slug = str(item.get("inurl") or "").strip()
                raw_t = str(item.get("type") or "creator").strip().lower()
                utype = "pornstar" if raw_t == "pornstar" else "creator"
            user_avatar = _normalize_thumb_url(item.get("imageUserAvatarUrl"))
            bound_uid = _extract_user_id_from_avatar_url(user_avatar)
            bound_slug = ""
            bound_name = ""
            display_user = item.get("displayUserModel")
            if isinstance(display_user, dict):
                du_id = display_user.get("id")
                if isinstance(du_id, int) and du_id > 0:
                    bound_uid = du_id
                du_parsed = parse_xhamster_target_from_url(str(display_user.get("pageURL") or ""))
                if du_parsed and du_parsed[0] == "users":
                    bound_slug = du_parsed[1]
                bound_name = str(display_user.get("name") or "").strip()
            avatar = (
                user_avatar
                or _normalize_thumb_url(item.get("imageThumbUrl"))
                or _normalize_thumb_url(item.get("logoThumbUrl"))
            )
            idx = _add_item(
                utype,
                slug,
                str(item.get("name") or slug),
                avatar,
                bound_username=bound_slug,
                bound_display_name=bound_name or bound_slug,
            )
            if idx is not None:
                if bound_uid is not None:
                    uid_to_creator_idx[bound_uid] = idx
                if bound_slug:
                    slug_to_creator_idx[bound_slug.lower()] = idx

        pag = initials.get("paginationProps") or initials.get("paginationComponent") or {}
        last_page = pag.get("lastPageNumber") if isinstance(pag, dict) else None
        if found_subscribed == 0 or not isinstance(last_page, int) or page_num >= last_page:
            break
    else:
        warnings.append("创作者订阅达到 20 页上限")

    # 2. Channels (/my/subscriptions/channels) - strictly require subscribed == True
    for page_num in range(1, 21):
        initials = await _page("channels", "频道", page_num)
        if initials is None:
            break
        layout = initials.get("layoutPage") if isinstance(initials.get("layoutPage"), dict) else {}
        entries = layout.get("channels") if isinstance(layout.get("channels"), list) else []
        if not entries:
            sec = initials.get("channelsSectionComponent")
            if isinstance(sec, dict) and isinstance(sec.get("channels"), list):
                entries = sec["channels"]
        if not entries:
            break
        found_subscribed = 0
        for item in entries:
            if not isinstance(item, dict):
                continue
            sub_model = item.get("subscriptionModel")
            if not (isinstance(sub_model, dict) and sub_model.get("subscribed") is True):
                continue
            found_subscribed += 1
            page_url = str(item.get("pageURL") or "").strip()
            parsed = parse_xhamster_target_from_url(page_url)
            slug = parsed[1] if parsed and parsed[0] == "channel" else str(item.get("inurl") or "").strip()
            avatar = (
                _normalize_thumb_url(item.get("logoThumbUrl"))
                or _normalize_thumb_url(item.get("imageThumbUrl"))
                or _normalize_thumb_url(item.get("thumbURL"))
            )
            _add_item("channel", slug, str(item.get("name") or slug), avatar)

        pag = initials.get("paginationProps") or initials.get("paginationComponent") or {}
        last_page = pag.get("lastPageNumber") if isinstance(pag, dict) else None
        if found_subscribed == 0 or not isinstance(last_page, int) or page_num >= last_page:
            break
    else:
        warnings.append("频道订阅达到 20 页上限")

    # 3. Official Users subscriptions (/my/subscriptions/users) - merge bound uploader alias onto creator row
    for page_num in range(1, 21):
        initials = await _page("users", "用户", page_num)
        if initials is None:
            break
        entries = initials.get("subscriptionsUsersCollection")
        if not isinstance(entries, list) or not entries:
            break
        for item in entries:
            if not isinstance(item, dict):
                continue
            uid = item.get("id")
            page_url = str(item.get("pageURL") or "").strip()
            parsed = parse_xhamster_target_from_url(page_url)
            slug = parsed[1] if parsed and parsed[0] == "users" else str(item.get("name") or "").strip()
            raw_name = html_lib.unescape(str(item.get("name") or slug).strip())
            matched_idx: Optional[int] = None
            if isinstance(uid, int) and uid in uid_to_creator_idx:
                matched_idx = uid_to_creator_idx[uid]
            elif slug and slug.lower() in slug_to_creator_idx:
                matched_idx = slug_to_creator_idx[slug.lower()]
            if matched_idx is not None:
                target_item = results[matched_idx]
                if slug and not target_item.bound_username:
                    target_item.bound_username = slug
                if raw_name and not target_item.bound_display_name:
                    target_item.bound_display_name = raw_name
                continue
            if not slug:
                continue
            avatar = (
                _normalize_thumb_url(item.get("thumbURL"))
                or _normalize_thumb_url(item.get("avatarURL"))
                or _normalize_thumb_url(item.get("imageUserAvatarUrl"))
            )
            _add_item("users", slug, raw_name or slug, avatar)

        pag = initials.get("subscriptionsUsersPaging")
        max_pages = pag.get("maxPages") if isinstance(pag, dict) else None
        if not isinstance(max_pages, int) or page_num >= max_pages:
            break
    else:
        warnings.append("用户订阅达到 20 页上限")

    if not successful_sections:
        raise SubscriptionFetchError("xHamster 订阅获取失败，请检查登录状态并重试")
    results.warning = "，".join(warnings)
    return results


async def fetch_xhamster_subscriptions(
    ctx: TaskHttpContext,
    timeout: float = 20.0,
) -> List[Tuple[str, str, str, str]]:
    """Fetch logged-in xHamster subscriptions as ``(target_type, username, display_name, avatar_url)``."""
    detailed = await fetch_xhamster_subscriptions_detailed(ctx, timeout=timeout)
    return [(it.target_type, it.username, it.display_name, it.avatar_url) for it in detailed]
