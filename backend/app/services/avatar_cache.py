"""Same-origin disk cache for tracked creator avatars."""

from __future__ import annotations

import asyncio
import contextlib
import hashlib
import os
import re
import tempfile
from pathlib import Path
from typing import Any, Dict, Optional, Tuple

import aiohttp

from ..db.repo import Repository, normalize_site
from ..parsers.urls import is_media_url
from .downloader import DOWNLOAD_HEADERS
from .http_proxy import MediaPolicyError, create_aiohttp_connector, effective_request_proxy, open_media_response

MAX_TARGET_AVATAR_BYTES = 2 * 1024 * 1024
AVATAR_VERSION_RE = re.compile(r"^[0-9a-f]{12}$")
_AVATAR_EXT_TO_MIME = {
    ".jpg": "image/jpeg",
    ".webp": "image/webp",
    ".png": "image/png",
    ".gif": "image/gif",
}
_TARGET_AVATARS_DIRNAME = "target_avatars"


def detect_avatar_image(raw: bytes) -> Optional[Tuple[str, str]]:
    if raw.startswith(b"\x89PNG\r\n\x1a\n"):
        return ".png", "image/png"
    if raw.startswith(b"\xff\xd8\xff"):
        return ".jpg", "image/jpeg"
    if len(raw) >= 12 and raw[:4] == b"RIFF" and raw[8:12] == b"WEBP":
        return ".webp", "image/webp"
    if raw.startswith((b"GIF87a", b"GIF89a")):
        return ".gif", "image/gif"
    return None


def avatar_cache_version(url: str, site: str) -> str:
    cleaned = str(url or "").strip()
    if not cleaned:
        return ""
    norm_site = normalize_site(site)
    if not is_media_url(cleaned, norm_site):
        return ""
    return hashlib.sha256(cleaned.encode("utf-8")).hexdigest()[:12]


def avatar_cache_url_for(target_id: int, avatar_url: str, site: str) -> str:
    if target_id <= 0:
        return ""
    version = avatar_cache_version(avatar_url, site)
    return f"/api/targets/{target_id}/avatar/{version}" if version else ""


def attach_avatar_cache_url(target: Dict[str, Any]) -> Dict[str, Any]:
    tid = int(target.get("id") or 0)
    raw_url = str(target.get("avatar_url") or "")
    site = str(target.get("site") or "pornhub")
    return {
        **target,
        "avatar_cache_url": avatar_cache_url_for(tid, raw_url, site),
    }


def _avatar_dir(data_dir: Path) -> Path:
    return data_dir / _TARGET_AVATARS_DIRNAME


def find_cached_target_avatar(data_dir: Path, target_id: int, version: str) -> Optional[Tuple[Path, str]]:
    if target_id <= 0 or not AVATAR_VERSION_RE.fullmatch(version or ""):
        return None
    directory = _avatar_dir(data_dir)
    if directory.is_symlink() or not directory.is_dir():
        return None
    prefix = f"{target_id}_{version}"
    for ext, mime in _AVATAR_EXT_TO_MIME.items():
        candidate = directory / f"{prefix}{ext}"
        if not candidate.is_symlink() and candidate.is_file():
            return candidate, mime
    return None


def _read_cached_avatar_bytes(data_dir: Path, target_id: int, version: str) -> Optional[Tuple[bytes, str]]:
    found = find_cached_target_avatar(data_dir, target_id, version)
    if not found:
        return None
    path, mime = found
    try:
        with path.open("rb") as handle:
            content = handle.read(MAX_TARGET_AVATAR_BYTES + 1)
    except OSError:
        return None
    if not content or len(content) > MAX_TARGET_AVATAR_BYTES or detect_avatar_image(content) is None:
        return None
    return content, mime


def remove_target_avatar_files(data_dir: Path, target_id: int, *, keep: Optional[Path] = None) -> None:
    if target_id <= 0:
        return
    directory = _avatar_dir(data_dir)
    if directory.is_symlink() or not directory.is_dir():
        return
    prefix = f"{target_id}_"
    with contextlib.suppress(OSError):
        for entry in directory.iterdir():
            if not entry.name.startswith(prefix) or entry == keep:
                continue
            if entry.is_symlink() or entry.is_file():
                with contextlib.suppress(OSError):
                    entry.unlink(missing_ok=True)


def _write_cached_avatar_bytes(data_dir: Path, target_id: int, version: str, ext: str, raw: bytes) -> None:
    directory = _avatar_dir(data_dir)
    directory.mkdir(parents=True, exist_ok=True)
    target_path = directory / f"{target_id}_{version}{ext}"
    draft: Optional[Path] = None
    try:
        with tempfile.NamedTemporaryFile(dir=directory, prefix=f".av-{target_id}-", delete=False) as handle:
            draft = Path(handle.name)
            handle.write(raw)
        os.replace(draft, target_path)
        draft = None
        remove_target_avatar_files(data_dir, target_id, keep=target_path)
    finally:
        if draft is not None:
            with contextlib.suppress(OSError):
                draft.unlink(missing_ok=True)


class AvatarCacheService:
    """Fetches, validates, and caches creator avatars on local disk with request deduplication."""

    def __init__(self, *, max_concurrent_fetches: int = 6) -> None:
        self._sem = asyncio.Semaphore(max(1, int(max_concurrent_fetches)))
        self._inflight: Dict[Tuple[int, str], asyncio.Task[Optional[Tuple[bytes, str]]]] = {}
        self._session_lock = asyncio.Lock()
        self._session: Optional[aiohttp.ClientSession] = None
        self._session_proxy: Optional[str] = None

    async def _get_session(self, proxy_url: Optional[str]) -> aiohttp.ClientSession:
        cleaned_proxy = (proxy_url or "").strip() or None
        async with self._session_lock:
            if self._session is not None and not self._session.closed and self._session_proxy == cleaned_proxy:
                return self._session
            old = self._session
            connector, _ = create_aiohttp_connector(cleaned_proxy, limit=24, limit_per_host=8)
            self._session = aiohttp.ClientSession(connector=connector)
            self._session_proxy = cleaned_proxy
        if old is not None and not old.closed:
            with contextlib.suppress(Exception):
                await old.close()
        return self._session

    async def aclose(self) -> None:
        for task in list(self._inflight.values()):
            task.cancel()
        if self._inflight:
            await asyncio.gather(*self._inflight.values(), return_exceptions=True)
            self._inflight.clear()
        async with self._session_lock:
            session = self._session
            self._session = None
            self._session_proxy = None
        if session is not None and not session.closed:
            with contextlib.suppress(Exception):
                await session.close()

    async def get_target_avatar(
        self,
        data_dir: Path,
        target_id: int,
        version: str,
        *,
        repo: Repository,
    ) -> Optional[Tuple[bytes, str]]:
        if target_id <= 0 or not AVATAR_VERSION_RE.fullmatch(version or ""):
            return None
        cached = await asyncio.to_thread(_read_cached_avatar_bytes, data_dir, target_id, version)
        if cached is not None:
            return cached

        key = (target_id, version)
        task = self._inflight.get(key)
        if task is None:
            task = asyncio.create_task(self._fetch_and_cache(data_dir, target_id, version, repo=repo))
            self._inflight[key] = task
        try:
            return await asyncio.shield(task)
        finally:
            if self._inflight.get(key) is task and task.done():
                self._inflight.pop(key, None)

    async def _fetch_and_cache(
        self,
        data_dir: Path,
        target_id: int,
        version: str,
        *,
        repo: Repository,
    ) -> Optional[Tuple[bytes, str]]:
        cached = await asyncio.to_thread(_read_cached_avatar_bytes, data_dir, target_id, version)
        if cached is not None:
            return cached

        target = await repo.get_target(target_id)
        if not target:
            return None
        avatar_url = str(target.get("avatar_url") or "").strip()
        site = normalize_site(target.get("site"))
        if avatar_cache_version(avatar_url, site) != version:
            return None

        settings = await repo.get_settings()
        proxy_url = settings.normalized_proxy
        timeout = aiohttp.ClientTimeout(total=10, sock_connect=5, sock_read=8)
        headers = {
            "User-Agent": DOWNLOAD_HEADERS["User-Agent"],
            "Accept": "image/avif,image/webp,image/apng,image/*,*/*;q=0.8",
        }
        try:
            async with self._sem:
                cached = await asyncio.to_thread(_read_cached_avatar_bytes, data_dir, target_id, version)
                if cached is not None:
                    return cached
                session = await self._get_session(proxy_url)
                req_proxy = effective_request_proxy(session, proxy_url)
                async with open_media_response(
                    session,
                    avatar_url,
                    headers=headers,
                    site=site,
                    proxy=req_proxy,
                    timeout=timeout,
                ) as resp:
                    if resp.status != 200:
                        return None
                    buf = bytearray()
                    async for chunk in resp.content.iter_chunked(32768):
                        buf.extend(chunk)
                        if len(buf) > MAX_TARGET_AVATAR_BYTES:
                            return None
                    raw = bytes(buf)
        except (aiohttp.ClientError, asyncio.TimeoutError, MediaPolicyError, OSError, ValueError):
            return None

        detected = detect_avatar_image(raw)
        if detected is None:
            return None
        ext, mime = detected
        with contextlib.suppress(OSError):
            await asyncio.to_thread(_write_cached_avatar_bytes, data_dir, target_id, version, ext, raw)
        return raw, mime
