"""Core async task queue, download-to-upload streaming pipeline, and auto-update runner."""

from __future__ import annotations

import asyncio
import contextlib
import inspect
import json
import os
import random
import shutil
import sqlite3
import time
import urllib.parse
from collections import defaultdict, deque
from dataclasses import dataclass
from pathlib import Path
from typing import Any, AsyncIterator, Awaitable, Callable, Dict, Iterable, List, Optional, Set, Tuple

import aiohttp

from ..cancel import StopRequested, until_stopped
from ..config import EnvSettings, RuntimeSettings
from ..db.repo import Repository, job_scan_incomplete, job_uses_item_counts, normalize_site, utc_now_iso
from ..parsers.http_session import TaskHttpContext
from ..parsers.list_scanner import (
    ListedVideo, build_target_list_url, parse_page_specs, parse_page_video_specs, scan_list_pages,
)
from ..parsers.target import (
    PH_ORIGIN,
    SubscribeAction,
    SubscribeResult,
    extract_subscribe_action,
    resolve_target_type,
    subscribe_from_action,
)
from ..parsers.video import (
    VideoDetail,
    build_video_page_url,
    collect_video_urls,
    extract_viewkey_from_url,
    fetch_video_details_batch,
    safe_video_page_url,
)
from ..parsers.xhamster import (
    XhFirstPages,
    build_xhamster_profile_url,
    build_xhamster_short_page_url,
    check_xhamster_cookie_valid,
    detect_site_from_url,
    extract_xhamster_subscribe_action_from_html,
    is_xhamster_short_url,
    is_xhamster_url,
    resolve_xhamster_target_with_profile,
)
from ..services.cookie import (
    CookieLoginResult,
    check_cookie_valid,
    format_cookie_valid_message,
    login_and_get_cookies,
    login_xhamster_and_get_cookies,
    prefer_cased_username,
)
from ..services.downloader import (
    DownloadDiskBudget,
    _await_file_io,
    download_mp4_with_resume,
    probe_download_size,
    read_download_checkpoint,
    remove_download_checkpoint,
)
from ..services.http_proxy import create_aiohttp_connector
from ..services.hls_downloader import (
    HLS_JOB_BUFFER_BYTES, HlsMemoryBudget, _read_hls_manifest, download_hls_to_mp4, is_hls_url,
)
from ..services.filename import (
    format_remote_video_filename,
    is_valid_video_file,
    is_within_directory,
    normalized_quality,
    sanitize_filename,
    video_filename_base,
)
from ..services.notifier import build_auto_update_report, send_serverchan
from ..services.uploader import (
    UploadBudget,
    UploadSessionCache,
    build_remote_dir,
    classify_rclone_limit_kind,
    delete_verified_source,
    detect_available_memory_bytes,
    file_snapshot,
    parse_upload_buffer_budget_override,
    resolve_upload_buffer_budget,
    upload_file_batch,
)
from .events import EventBus
from .disk_scheduler import AdaptiveDiskScheduler, SmartUploadPool, UploadQueuedItem
from .memory import reclaim_memory


def _split_csv_set(raw: Optional[str], lower: bool = False) -> Optional[Set[str]]:
    if not raw or not str(raw).strip():
        return None
    parts = [p.strip() for p in str(raw).replace("，", ",").split(",") if p.strip()]
    if not parts:
        return None
    return {p.lower() for p in parts} if lower else set(parts)


def _quality_set(raw: Optional[str]) -> Optional[Set[str]]:
    return {q for part in (_split_csv_set(raw) or ()) if (q := normalized_quality(part))} or None


def _quality_height(quality: str) -> int:
    norm = normalized_quality(quality)
    return int(norm) if norm.isdigit() else 0


def _ledger_quality_satisfies_request(
    ledger: Optional[Dict[str, Any]],
    requested: Optional[Set[str]],
    *,
    item_quality: str = "",
    page_url: Optional[str] = None,
) -> bool:
    """Return True if an already-recorded video's quality satisfies ``requested``."""
    if not ledger:
        return False
    if not requested:
        return True
    saved = normalized_quality(ledger.get("quality") or "")
    if not saved:
        return False
    norm_item = normalized_quality(item_quality)
    if norm_item:
        return saved == norm_item
    if saved not in requested:
        return False
    saved_h = _quality_height(saved)
    max_req_h = max((_quality_height(q) for q in requested), default=0)
    return len(requested) == 1 or (saved_h > 0 and saved_h >= max_req_h)


def _uploaded_ledger_satisfies_request(
    ledger: Optional[Dict[str, Any]],
    requested: Optional[Set[str]],
    *,
    item_quality: str = "",
    page_url: Optional[str] = None,
) -> bool:
    return (
        bool(ledger)
        and ledger.get("status") == "uploaded"
        and _ledger_quality_satisfies_request(ledger, requested, item_quality=item_quality, page_url=page_url)
    )


def _effective_auto_upload(params: Dict[str, Any], settings: RuntimeSettings) -> bool:
    opt_in = params.get("auto_upload")
    return opt_in is True or (opt_in is None and settings.uploader_enabled)


def _item_site(item: Dict[str, Any]) -> str:
    return "xhamster" if is_xhamster_url(item.get("page_url")) else normalize_site(item.get("site"))


def _item_key(viewkey: str, page_url: str) -> str:
    return viewkey or extract_viewkey_from_url(page_url) or page_url


def _target_folder_name(
    username: Optional[str],
    target_type: str,
    site: str = "pornhub",
    *,
    page_url: Optional[str] = None,
) -> str:
    t = (target_type or "model").strip().lower()
    s = normalize_site(site)
    if t == "liked":
        base = "My_Liked_Videos"
    elif s == "xhamster" and t == "favorites":
        base = "My_Favorites"
    else:
        clean = sanitize_filename(username or "Ungrouped")
        base = f"{clean}_favorites" if t == "favorites" else clean
    if s == "xhamster" and is_xhamster_short_url(page_url):
        return f"{base}/shorts"
    return base


@dataclass
class _PendingParseSpec:
    item_id: int
    page_url: str
    page_num: int
    item_num: int
    default_uploader: str
    default_type: str
    group_by_uploader: bool = False
    uploader_hint: Optional[Tuple[str, str]] = None
    site: str = "pornhub"


async def _invoke_upload_file_batch(
    *,
    download_dir: Path,
    uploader_folder: str,
    files_by_viewkey: Dict[str, Path],
    settings: RuntimeSettings,
    cancel_event: Optional[asyncio.Event],
    session_cache: UploadSessionCache,
    on_progress: Optional[Callable[[str, int, int, float, str], None]],
    on_file_verified: Optional[Callable[[str, Any, str, str], Awaitable[None]]] = None,
    remote_names_by_viewkey: Optional[Dict[str, str]] = None,
    site: str = "pornhub",
):
    """Invoke `upload_file_batch`, staying compatible with legacy 5-arg test mocks."""
    params = inspect.signature(upload_file_batch).parameters
    has_var_kw = any(p.kind == inspect.Parameter.VAR_KEYWORD for p in params.values())
    kwargs: Dict[str, Any] = {
        "download_dir": download_dir,
        "uploader_folder": uploader_folder,
        "files_by_viewkey": files_by_viewkey,
        "settings": settings,
        "cancel_event": cancel_event,
    }
    if has_var_kw or "session_cache" in params:
        kwargs["session_cache"] = session_cache
    if has_var_kw or "on_progress" in params:
        kwargs["on_progress"] = on_progress
    if on_file_verified is not None and (has_var_kw or "on_file_verified" in params):
        kwargs["on_file_verified"] = on_file_verified
    if remote_names_by_viewkey and (has_var_kw or "remote_names_by_viewkey" in params):
        kwargs["remote_names_by_viewkey"] = remote_names_by_viewkey
    if has_var_kw or "site" in params:
        kwargs["site"] = normalize_site(site)
    return await upload_file_batch(**kwargs)


REMOTE_UPLOAD_LIMIT_COOLDOWN_SECONDS = 6 * 3600.0
REMOTE_STORAGE_FULL_COOLDOWN_SECONDS = 24 * 3600.0


class TempFilesInUse(RuntimeError):
    """An active or queued task owns the checkpoints."""


class TaskManager:
    """In-process async job orchestrator replacing CLI subprocess execution."""

    def __init__(self, env: EnvSettings, repo: Repository, events: EventBus) -> None:
        self.env = env
        self.repo = repo
        self.events = events

        self._queue: asyncio.Queue[Tuple[int, int]] = asyncio.Queue()
        self._pending_tokens: Dict[int, int] = {}
        self._enqueue_seq = 0
        self._queue_lock = asyncio.Lock()
        self._worker_task: Optional[asyncio.Task] = None
        self._stopping = False
        self._worker_degraded = False
        self._current_job_id: Optional[int] = None
        self._current_cancel_event: Optional[asyncio.Event] = None
        self._cancelling_job_id: Optional[int] = None
        self._finalizing_job_id: Optional[int] = None
        self._current_halt_reason: str = ""
        self._last_cookie_valid: Optional[bool] = None
        self._last_cookie_message: str = "未检测"
        self._last_xh_cookie_valid: Optional[bool] = None
        self._last_xh_cookie_message: str = "未检测"
        self._current_xh_ctx: Optional[TaskHttpContext] = None
        self._remote_cooldowns: Dict[str, Tuple[float, str]] = {}
        self._rr_remote_cursor: int = 0
        self._pending_upload_cursor: Optional[Tuple[str, str]] = None

    def clear_remote_cooldowns(self, remotes: Optional[Iterable[str]] = None) -> None:
        """Reset in-memory quota cooldowns for specified remotes (or all when ``remotes`` is None)."""
        if remotes is None:
            self._remote_cooldowns.clear()
            self._rr_remote_cursor = 0
            return
        for remote in remotes:
            key = str(remote or "").strip().rstrip(":").lower()
            if key:
                self._remote_cooldowns.pop(key, None)

    def get_remote_cooldowns_snapshot(self) -> Dict[str, Dict[str, Any]]:
        """Return currently active (non-expired) remote cooldowns."""
        now = time.monotonic()
        expired = [k for k, (until, _) in self._remote_cooldowns.items() if until <= now]
        for k in expired:
            self._remote_cooldowns.pop(k, None)
        return {
            k: {
                "remaining_seconds": max(0, int(until - now)),
                "reason": reason,
            }
            for k, (until, reason) in self._remote_cooldowns.items()
        }

    def _effective_rclone_chain(self, settings: RuntimeSettings) -> List[str]:
        chain = settings.rclone_remote_chain()
        if chain:
            return chain
        fallback = (settings.rclone_remote or "pikpak").strip().rstrip(":")
        return [fallback] if fallback else ["pikpak"]

    def _is_remote_on_cooldown(self, remote: str, *, now: Optional[float] = None) -> bool:
        key = str(remote or "").strip().rstrip(":").lower()
        if not key:
            return False
        entry = self._remote_cooldowns.get(key)
        if entry is None:
            return False
        cur = time.monotonic() if now is None else now
        if entry[0] <= cur:
            self._remote_cooldowns.pop(key, None)
            return False
        return True

    def _mark_remote_exhausted(self, remote: str, reason: str) -> bool:
        """Put ``remote`` on cooldown after hitting a hard upload/storage limit.

        Returns ``True`` when the remote newly transitions into cooldown so concurrent
        upload workers emit the switch warning only once.
        """
        key = str(remote or "").strip().rstrip(":").lower()
        if not key:
            return False
        now = time.monotonic()
        existing = self._remote_cooldowns.get(key)
        was_active = existing is not None and existing[0] > now
        kind = classify_rclone_limit_kind(reason)
        duration = (
            REMOTE_STORAGE_FULL_COOLDOWN_SECONDS
            if kind == "storage_full"
            else REMOTE_UPLOAD_LIMIT_COOLDOWN_SECONDS
        )
        self._remote_cooldowns[key] = (now + duration, reason)
        return not was_active

    def _prepare_rclone_chain_for_job(self, settings: RuntimeSettings) -> Tuple[List[str], List[str]]:
        """Return ``(full_chain, skipped_cooldown_remotes)`` for a newly started job.

        If every configured remote is currently cooled down (e.g. single-remote user
        retrying manually later, or all drives were previously exhausted), clear their
        cooldowns so the new job probes fresh rather than failing immediately.
        """
        chain = self._effective_rclone_chain(settings)
        now = time.monotonic()
        skipped = [r for r in chain if self._is_remote_on_cooldown(r, now=now)]
        if len(skipped) >= len(chain):
            self.clear_remote_cooldowns(chain)
            return chain, []
        return chain, skipped

    def _pick_upload_remote(
        self,
        settings: RuntimeSettings,
        *,
        exclude: Optional[Set[str]] = None,
        advance_cursor: bool = True,
    ) -> Optional[str]:
        """Select the next non-exhausted remote according to ``rclone_remote_strategy``."""
        chain = self._effective_rclone_chain(settings)
        excluded = {r.lower() for r in (exclude or set())}
        now = time.monotonic()
        available = [
            r
            for r in chain
            if r.lower() not in excluded and not self._is_remote_on_cooldown(r, now=now)
        ]
        if not available:
            return None
        strategy = getattr(settings, "rclone_remote_strategy", "failover")
        if strategy == "round_robin" and len(available) > 1:
            idx = self._rr_remote_cursor % len(available)
            if advance_cursor:
                self._rr_remote_cursor += 1
            return available[idx]
        return available[0]

    def start(self) -> None:
        if self._worker_task is None or self._worker_task.done():
            self._stopping = False
            self._worker_degraded = False
            self._worker_task = asyncio.create_task(self._supervise_worker(), name="phdl-task-worker")

    async def _supervise_worker(self) -> None:
        while not self._stopping:
            try:
                await self._worker_loop()
                return
            except Exception as err:
                self._worker_degraded = True
                self.events.emit_log("ERROR", f"任务队列异常，等待存储恢复: {err}")

            delay = 0.5
            while not self._stopping:
                await asyncio.sleep(delay)
                if self._stopping:
                    return
                try:
                    # The previous consumer has unwound, including all pipeline workers.
                    await self.repo.recover_interrupted_jobs()
                    await self.restore_queued_jobs()
                except Exception as err:
                    self.events.emit_log("WARNING", f"任务队列恢复失败: {err}")
                    delay = min(30.0, delay * 2)
                    continue
                self._worker_degraded = False
                self.events.broadcast("resync_required", {})
                break

    async def _restore_queued_locked(self) -> int:
        restored = 0
        for job_id in await self.repo.list_queued_job_ids():
            if job_id not in self._pending_tokens and job_id != self._current_job_id:
                self._enqueue(job_id)
                restored += 1
        return restored

    async def restore_queued_jobs(self) -> int:
        async with self._queue_lock:
            return await self._restore_queued_locked()

    async def stop(self) -> None:
        self._stopping = True
        worker = self._worker_task
        if worker is None:
            return
        if self._current_cancel_event is not None:
            self._current_cancel_event.set()
            await asyncio.wait({worker}, timeout=5.0)
        if not worker.done():
            worker.cancel()
        try:
            await worker
        except asyncio.CancelledError:
            pass
        except Exception as err:
            self.events.emit_log("ERROR", f"任务队列已退出: {err}")
        finally:
            self._worker_task = None

    @property
    def worker_healthy(self) -> bool:
        return self._stopping or (
            not self._worker_degraded and self._worker_task is not None and not self._worker_task.done()
        )

    @property
    def current_job_id(self) -> Optional[int]:
        return self._current_job_id

    @property
    def cancelling_job_id(self) -> Optional[int]:
        return self._cancelling_job_id

    @property
    def queued_count(self) -> int:
        return len(self._pending_tokens)

    @property
    def cookie_status(self) -> Dict[str, Any]:
        return {"valid": self._last_cookie_valid, "message": self._last_cookie_message}

    def set_cookie_status(self, valid: Optional[bool], message: str) -> None:
        self._last_cookie_valid = valid
        self._last_cookie_message = self.repo.redact_diagnostic(message)
        self.events.broadcast("overview_changed", {})

    def reset_cookie_status(self) -> None:
        self._last_cookie_valid = None
        self._last_cookie_message = "未检测"
        self.events.broadcast("overview_changed", {})

    @property
    def xh_cookie_status(self) -> Dict[str, Any]:
        return {"valid": self._last_xh_cookie_valid, "message": self._last_xh_cookie_message}

    def set_xh_cookie_status(self, valid: Optional[bool], message: str) -> None:
        self._last_xh_cookie_valid = valid
        self._last_xh_cookie_message = self.repo.redact_diagnostic(message)
        self.events.broadcast("overview_changed", {})

    def reset_xh_cookie_status(self) -> None:
        self._last_xh_cookie_valid = None
        self._last_xh_cookie_message = "未检测"
        self.events.broadcast("overview_changed", {})

    def _ctx_for_site(self, default_ctx: TaskHttpContext, site: str) -> TaskHttpContext:
        if normalize_site(site) == "xhamster" and self._current_xh_ctx is not None:
            return self._current_xh_ctx
        return default_ctx

    async def _release_idle_http_sessions(self, ctx: TaskHttpContext) -> None:
        await ctx.release_idle_session()
        if self._current_xh_ctx is not None:
            await self._current_xh_ctx.release_idle_session()

    def _enqueue(self, job_id: int) -> None:
        self._enqueue_seq += 1
        self._pending_tokens[job_id] = self._enqueue_seq
        self._queue.put_nowait((job_id, self._enqueue_seq))

    async def _persist_queued_locked(
        self, write: Awaitable[Optional[Dict[str, Any]]],
    ) -> Optional[Dict[str, Any]]:
        """Keep the queue lock until the durable write and token registration have settled."""
        async def persist() -> Optional[Dict[str, Any]]:
            try:
                job = await write
                if job is not None:
                    self._enqueue(int(job["id"]))
                return job
            except BaseException:
                # Even a read-back failure can follow a successful commit.
                await self._restore_queued_locked()
                raise

        task = asyncio.create_task(persist())
        try:
            return await asyncio.shield(task)
        except asyncio.CancelledError:
            while not task.done():
                try:
                    await asyncio.shield(task)
                except asyncio.CancelledError:
                    continue
                except Exception:
                    break
            if not task.cancelled():
                task.exception()
            raise

    async def enqueue_job(
        self,
        kind: str,
        label: str,
        params: Dict[str, Any],
        trigger: str = "manual",
    ) -> Dict[str, Any]:
        async with self._queue_lock:
            job = await self._persist_queued_locked(
                self.repo.create_job(kind=kind, label=label, params=params, trigger=trigger)
            )
            assert job is not None
            job_id = int(job["id"])
        self.events.broadcast("job_updated", job)
        self.events.broadcast("overview_changed", {})
        self.events.emit_log("INFO", f"任务已入队: {label}", job_id=job_id)
        return job

    async def enqueue_scheduled_job(self, date: str) -> Optional[int]:
        async with self._queue_lock:
            job = await self._persist_queued_locked(self.repo.create_scheduled_job(date))
            if job is None:
                return None
        self.events.broadcast("job_updated", job)
        self.events.broadcast("overview_changed", {})
        return job["id"]

    async def cancel_job(self, job_id: int) -> bool:
        async with self._queue_lock:
            if self._current_job_id == job_id and self._current_cancel_event is not None:
                if self._finalizing_job_id == job_id:
                    return False
                if self._cancelling_job_id != job_id:
                    self._begin_cancelling_job(job_id, self._current_cancel_event)
                    self.events.emit_log("INFO", "收到停止指令，正在安全中止当前任务...", job_id=job_id)
                    self.events.broadcast("overview_changed", {})
                return True
            updated = await self.repo.cancel_queued_job(job_id)
            if updated:
                self._pending_tokens.pop(job_id, None)
                self._discard_stale_tokens()
        if updated:
            self.events.broadcast("job_updated", updated)
            self.events.broadcast("job_items_changed", {"job_id": job_id})
            self.events.broadcast("overview_changed", {})
            self.events.emit_log("WARNING", "已取消排队中的任务", job_id=job_id)
            return True
        return False

    def _begin_cancelling_job(self, job_id: int, cancel_event: asyncio.Event) -> None:
        cancel_event.set()
        if self._current_job_id == job_id:
            self._cancelling_job_id = job_id
            self.events.set_job_cancelling(job_id)
            self.events.clear_job_progress(job_id)

    def _discard_stale_tokens(self) -> None:
        if self._queue.qsize() <= len(self._pending_tokens) + 64:
            return
        for _ in range(self._queue.qsize()):
            job_id, token = self._queue.get_nowait()
            if self._pending_tokens.get(job_id) == token:
                self._queue.put_nowait((job_id, token))
            self._queue.task_done()

    async def resume_job_in_place(self, job_id: int) -> Tuple[Optional[Dict[str, Any]], str, int]:
        active_error = "运行或排队中的任务无法重试，请先停止"
        async with self._queue_lock:
            job = await self.repo.get_job(job_id)
            if job is None:
                return None, "源任务不存在", 404
            if job["status"] in {"queued", "scanning", "running"} or self._current_job_id == job_id:
                return None, active_error, 409

            kind, params = job["kind"], job["params"]
            export_only = bool(params.get("export_only"))
            replayable = job["status"] in {"cancelled", "failed", "partial_failed"}
            item_resets = None
            if kind == "enrich_metadata":
                if await self.repo.count_baseline_metadata_candidates() == 0 and not replayable:
                    return None, "没有仍需补全元数据的基线视频", 400
                mode = "enrich"
            else:
                auto_upload = _effective_auto_upload(params, await self.repo.get_settings())
                retryable = await self.repo.list_retryable_job_items(job_id, auto_upload=auto_upload)
                has_scan_gap = any(marker in job["error_message"] for marker in ("扫描未完成", "目标检查失败"))
                if replayable and (
                    export_only or kind in {"baseline_sync", "check_updates"}
                    or (has_scan_gap and kind != "retry_items")
                    or not retryable
                ):
                    mode = "rescan"
                elif retryable:
                    mode = "items"
                else:
                    return None, "该任务没有失败或未完成的条目", 400
                if mode == "items" or (
                    mode == "rescan" and kind in {"manual_target", "manual_urls", "auto_update", "resume_temp"}
                ):
                    item_resets = await asyncio.to_thread(self._resume_item_resets, retryable)

            requeued = await self._persist_queued_locked(self.repo.requeue_job_in_place(
                job_id, params_patch={"resume_mode": mode}, clear_export_text=export_only, item_resets=item_resets,
            ))
            if requeued is None:
                if await self.repo.get_job(job_id) is None:
                    return None, "源任务不存在", 404
                return None, active_error, 409

        self.events.broadcast("job_updated", requeued)
        self.events.broadcast("job_items_changed", {"job_id": job_id})
        self.events.broadcast("overview_changed", {})
        self.events.emit_log("INFO", f"原任务已重新入队: {requeued['label']}", job_id=job_id)
        return requeued, "", 200

    async def _worker_loop(self) -> None:
        while not self._stopping:
            job_id, token = await self._queue.get()
            try:
                async with self._queue_lock:
                    if self._pending_tokens.get(job_id) != token:
                        continue
                    if self._stopping:
                        self._queue.put_nowait((job_id, token))
                        return
                    del self._pending_tokens[job_id]
                try:
                    await self._run_job(job_id)
                except Exception as err:
                    self._publish_job_finished(job_id, await self._fail_job(job_id, err))
                finally:
                    with contextlib.suppress(Exception):
                        await self.repo.prune_old_jobs(200)
                    with contextlib.suppress(Exception):
                        await reclaim_memory(self.repo.db)
            except asyncio.CancelledError:
                if self._pending_tokens.get(job_id) == token:
                    self._queue.put_nowait((job_id, token))
                raise
            finally:
                self._queue.task_done()

    async def _commit_job(
        self, job_id: int, status: str, message: str, *,
        cancel_requested: Optional[Callable[[], bool]] = None, cancel_items: bool = False,
    ) -> Optional[Dict[str, Any]]:
        def begin_finalizing() -> None:
            self._finalizing_job_id = job_id

        try:
            return await self.repo.finish_job(
                job_id, status, message, cancel_items=cancel_items,
                cancel_requested=cancel_requested if not self._current_halt_reason else None,
                on_finalizing=begin_finalizing,
            )
        except BaseException:
            self._finalizing_job_id = None
            raise

    async def _fail_job(self, job_id: int, err: Exception) -> Optional[Dict[str, Any]]:
        self.events.emit_log("ERROR", f"任务执行发生未捕获异常: {err}", job_id=job_id)
        if isinstance(err, sqlite3.OperationalError):
            await asyncio.sleep(0.2)
        for attempt in range(5):
            try:
                job = await self.repo.get_job(job_id)
                if job and job["status"] == "queued":
                    async with self._queue_lock:
                        if self._cancelling_job_id == job_id:
                            return await self.repo.cancel_queued_job(job_id)
                        if not self._stopping and job_id not in self._pending_tokens:
                            self._enqueue(job_id)
                    return None
                if not job or job["status"] not in {"scanning", "running"}:
                    return job
                message = str(err)
                if job_scan_incomplete(job) or any(
                    marker in job["error_message"] for marker in ("扫描未完成", "目标检查失败")
                ):
                    message = f"扫描未完成：{message}"
                # An internal pipeline failure also sets the stop event to wake sibling workers.
                return await self._commit_job(
                    job_id, "failed", message, cancel_requested=lambda: self._cancelling_job_id == job_id,
                )
            except sqlite3.OperationalError:
                if attempt == 4:
                    raise
                await asyncio.sleep(0.2 * 2 ** attempt)

    async def _cancel_active_job(self, job_id: int, message: str) -> Optional[Dict[str, Any]]:
        job = await self.repo.get_job(job_id)
        if job is None:
            return None
        if job_scan_incomplete(job) or any(marker in job["error_message"] for marker in ("扫描未完成", "目标检查失败")):
            message = f"扫描未完成，{message}"
        return await self._commit_job(job_id, "cancelled", message, cancel_items=True)

    async def _require_cookie_snapshot(
        self, prefix: str, settings: RuntimeSettings, username: str = "",
    ) -> RuntimeSettings:
        current = await self.repo.save_cookie_check(prefix, settings, username)
        if current is None:
            raise RuntimeError("Cookie 检测期间凭据或代理设置已更新，请重新运行任务。")
        return current

    async def _ensure_valid_cookie(
        self,
        settings: RuntimeSettings,
        job_id: int,
        *,
        notify_on_failure: bool = False,
        cancel_event: Optional[asyncio.Event] = None,
    ) -> Optional[RuntimeSettings]:
        self.events.emit_log("INFO", "[PornHub Cookie] 正在验证有效性...", job_id=job_id)
        if settings.ph_cookie.strip():
            check = await check_cookie_valid(
                settings.ph_cookie,
                proxy_url=settings.normalized_proxy,
                timeout=settings.request_timeout,
            )
            resolved_user = prefer_cased_username(check.logged_in_username, settings.ph_logged_in_username) if check.valid else ""
            settings = await self._require_cookie_snapshot("ph", settings, resolved_user)
            if check.valid:
                status_msg = format_cookie_valid_message(resolved_user)
                self.set_cookie_status(True, status_msg)
                self.events.emit_log("INFO", f"[PornHub Cookie] {status_msg}。", job_id=job_id)
                return settings
            self.events.emit_log(
                "WARNING",
                f"[PornHub Cookie] 校验未通过 ({check.message})，尝试自动登录刷新...",
                job_id=job_id,
            )
        else:
            self.events.emit_log("WARNING", "[PornHub Cookie] 未配置 Cookie，尝试自动登录刷新...", job_id=job_id)

        if settings.ph_username.strip() and settings.ph_password.strip():
            persisted: List[RuntimeSettings] = []

            async def _persist_ph(res: CookieLoginResult) -> None:
                if not (res.success and res.cookie_str):
                    return
                updated = await self.repo.save_refreshed_cookie("ph", settings, res.cookie_str, res.logged_in_username)
                if updated is None:
                    return
                resolved_user = (res.logged_in_username or updated.ph_logged_in_username or "").strip()
                self.set_cookie_status(True, format_cookie_valid_message(resolved_user))
                persisted.append(updated)

            login_res = await login_and_get_cookies(
                settings.ph_username,
                settings.ph_password,
                proxy_url=settings.normalized_proxy,
                timeout=settings.request_timeout,
                yescaptcha_enabled=settings.yescaptcha_enabled,
                yescaptcha_client_key=settings.yescaptcha_client_key,
                yescaptcha_task_type=settings.yescaptcha_ph_task_type,
                yescaptcha_timeout_seconds=settings.yescaptcha_timeout_seconds,
                on_log=lambda level, message: self.events.emit_log(level, message, job_id=job_id),
                cancel_event=cancel_event,
                on_success=_persist_ph,
            )
            if login_res.success and login_res.cookie_str:
                if not persisted:
                    await _persist_ph(login_res)
                if persisted:
                    return persisted[-1]
                err_msg = "登录期间连接配置已变更，请重试"
            else:
                err_msg = login_res.message
        else:
            err_msg = "未配置有效 Cookie，且未填写 PornHub 账号密码"

        await self._require_cookie_snapshot("ph", settings)
        self.set_cookie_status(False, err_msg)
        self.events.emit_log("ERROR", f"[PornHub Cookie] 准备失败: {err_msg}", job_id=job_id)
        if notify_on_failure:
            await send_serverchan(
                "PH-DL 告警：Cookie 失效",
                f"定时追更因 Cookie 失效中止：{self._last_cookie_message}\n请打开 Web 面板在【系统设置】中手动粘贴浏览器 Cookie。",
                settings,
            )
        return None

    async def _update_check_targets(self, params: Dict[str, Any]) -> List[Dict[str, Any]]:
        target_ids = params.get("target_ids")
        if not target_ids:
            return await self.repo.list_targets(enabled_only=True, exclude_baseline_pending=True)
        targets = []
        for tid in target_ids:
            target = await self.repo.get_target(int(tid))
            if target:
                targets.append(target)
        return targets

    async def _job_site_requirements(
        self,
        kind: str,
        params: Dict[str, Any],
        *,
        job_id: Optional[int] = None,
        update_targets: Optional[List[Dict[str, Any]]] = None,
    ) -> Tuple[bool, bool, bool]:
        """Return ``(needs_ph_cookie, needs_xh_cookie, needs_xh_ctx)`` for a job."""
        resume_mode = params.get("resume_mode")
        pending_sites: Set[str] = set()
        if job_id is not None and (
            resume_mode == "items" or (resume_mode == "rescan" and kind in {"auto_update", "resume_temp"})
        ):
            pending_items = await self.repo.list_job_items(job_id, status="pending")
            pending_sites = {
                _item_site(item) for item in pending_items
                if kind not in {"auto_update", "check_updates"} or not item.get("local_path")
            }
            if resume_mode == "items":
                return "pornhub" in pending_sites, False, any(_item_site(item) == "xhamster" for item in pending_items)

        if kind == "manual_target":
            site = normalize_site(params.get("site"))
            if site == "xhamster":
                utype = str(params.get("target_type") or "").strip().lower()
                return False, utype == "favorites", True
            return True, False, False

        if kind == "manual_urls":
            urls = [str(u).strip() for u in (params.get("urls") or []) if str(u).strip()]
            if not urls:
                return True, False, False
            has_xh = any(is_xhamster_url(u) for u in urls)
            has_ph = any(not is_xhamster_url(u) for u in urls)
            return has_ph, False, has_xh

        if kind == "baseline_sync":
            target_id = params.get("target_id")
            target = await self.repo.get_target(int(target_id)) if target_id else None
            if target and normalize_site(target.get("site")) == "xhamster":
                return False, str(target.get("target_type") or "").lower() == "favorites", True
            return True, False, False

        if kind in {"auto_update", "check_updates"}:
            targets = update_targets if update_targets is not None else await self._update_check_targets(params)
            sites = pending_sites | {normalize_site(t.get("site")) for t in targets}
            needs_xh_cookie = any(
                normalize_site(t.get("site")) == "xhamster"
                and str(t.get("target_type") or "").lower() == "favorites"
                for t in targets
            )
            return "pornhub" in sites, needs_xh_cookie, "xhamster" in sites

        if kind == "retry_items":
            source_job_id = int(params.get("source_job_id") or 0)
            source_items = await self.repo.list_job_items(source_job_id) if source_job_id else []
            retryable = [
                it for it in source_items
                if it["status"] in {"failed", "cancelled", "pending", "downloading", "remuxing", "downloaded", "uploading"}
            ]
            if not retryable:
                return True, False, False
            has_xh = any(
                normalize_site(it.get("site")) == "xhamster" or is_xhamster_url(it.get("page_url"))
                for it in retryable
            )
            has_ph = any(
                normalize_site(it.get("site")) == "pornhub" and not is_xhamster_url(it.get("page_url"))
                for it in retryable
            )
            return has_ph, False, has_xh

        if kind == "resume_temp":
            temp_files = await asyncio.to_thread(self.list_temp_files)
            if not temp_files and not pending_sites:
                return True, False, False
            sites = pending_sites | {normalize_site(tf.get("site")) for tf in temp_files}
            return "pornhub" in sites, False, "xhamster" in sites

        if kind == "enrich_metadata":
            limit = int(params.get("limit") or 0)
            resumed = params.get("resume_mode") == "enrich"
            candidates = await self.repo.list_baseline_metadata_candidates(
                limit=limit, site=params.get("site") or "", resume_job_id=job_id if resumed else None, site_only=True,
            )
            has_xh = any(
                normalize_site(c.get("site")) == "xhamster"
                for c in candidates
            )
            has_ph = any(
                normalize_site(c.get("site")) == "pornhub"
                for c in candidates
            )
            return has_ph, False, has_xh

        return True, False, False

    async def _ensure_valid_xh_cookie(
        self,
        settings: RuntimeSettings,
        job_id: int,
        *,
        cancel_event: Optional[asyncio.Event] = None,
    ) -> Optional[RuntimeSettings]:
        self.events.emit_log("INFO", "[xHamster Cookie] 正在验证有效性...", job_id=job_id)
        if settings.xh_cookie.strip():
            valid, msg, username = await check_xhamster_cookie_valid(
                settings.xh_cookie,
                proxy_url=settings.normalized_proxy,
                timeout=settings.request_timeout,
            )
            resolved_user = prefer_cased_username(username, settings.xh_logged_in_username) if valid else ""
            settings = await self._require_cookie_snapshot("xh", settings, resolved_user)
            if valid:
                status_msg = format_cookie_valid_message(resolved_user)
                self.set_xh_cookie_status(True, status_msg)
                self.events.emit_log("INFO", f"[xHamster Cookie] {status_msg}。", job_id=job_id)
                return settings
            self.events.emit_log(
                "WARNING",
                f"[xHamster Cookie] 校验未通过 ({msg})，尝试自动登录刷新...",
                job_id=job_id,
            )
        else:
            self.events.emit_log("WARNING", "[xHamster Cookie] 未配置 Cookie，尝试自动登录刷新...", job_id=job_id)

        if settings.xh_username.strip() and settings.xh_password.strip():
            persisted: List[RuntimeSettings] = []

            async def _persist_xh(res: CookieLoginResult) -> None:
                if not (res.success and res.cookie_str):
                    return
                updated = await self.repo.save_refreshed_cookie("xh", settings, res.cookie_str, res.logged_in_username)
                if updated is None:
                    return
                resolved_user = (res.logged_in_username or updated.xh_logged_in_username or "").strip()
                self.set_xh_cookie_status(True, format_cookie_valid_message(resolved_user))
                persisted.append(updated)

            login_res = await login_xhamster_and_get_cookies(
                settings.xh_username,
                settings.xh_password,
                proxy_url=settings.normalized_proxy,
                timeout=settings.request_timeout,
                yescaptcha_enabled=settings.yescaptcha_enabled,
                yescaptcha_client_key=settings.yescaptcha_client_key,
                yescaptcha_task_type=settings.yescaptcha_xh_task_type,
                yescaptcha_timeout_seconds=settings.yescaptcha_timeout_seconds,
                on_log=lambda lvl, message: self.events.emit_log(lvl, message, job_id=job_id),
                cancel_event=cancel_event,
                on_success=_persist_xh,
            )
            if login_res.success and login_res.cookie_str:
                if not persisted:
                    await _persist_xh(login_res)
                if persisted:
                    return persisted[-1]
                err_msg = "登录期间连接配置已变更，请重试"
            else:
                err_msg = login_res.message or "xHamster 自动登录失败"
        elif settings.xh_cookie.strip():
            err_msg = "xHamster Cookie 已失效，且未配置 xHamster 账号密码"
        else:
            err_msg = "xHamster 收藏夹需要登录 xHamster 账号或粘贴有效 Cookie，请在【系统设置 → Cookie 与账号】中配置"

        await self._require_cookie_snapshot("xh", settings)
        self.set_xh_cookie_status(False, err_msg)
        self.events.emit_log("ERROR", f"[xHamster Cookie] 准备失败: {err_msg}", job_id=job_id)
        return None

    def _publish_job_finished(self, job_id: int, finished: Optional[Dict[str, Any]]) -> None:
        if self._finalizing_job_id == job_id:
            self._finalizing_job_id = None
        if self._current_job_id == job_id:
            self._current_job_id = None
            self._current_cancel_event = None
            self._cancelling_job_id = None
            self._current_halt_reason = ""
        self.events.clear_job_progress(job_id)
        self.events.clear_job_cancelling(job_id)
        if finished:
            if finished["status"] != "completed":
                self.events.broadcast("job_items_changed", {"job_id": job_id})
            self.events.broadcast("job_updated", finished)
        self.events.broadcast("overview_changed", {})

    async def _run_job(self, job_id: int) -> None:
        cancel_event = asyncio.Event()
        self._pending_tokens.pop(job_id, None)
        self._current_job_id = job_id
        self._current_cancel_event = cancel_event
        self._current_halt_reason = ""
        self._current_xh_ctx = None

        finished = None
        try:
            try:
                started = await self.repo.claim_queued_job(job_id)
                if not started:
                    return
                if cancel_event.is_set():
                    raise StopRequested
                self.events.broadcast("job_updated", started)
                self.events.broadcast("overview_changed", {})
                finished = await self._execute_job(job_id, started, cancel_event)
            except StopRequested:
                finished = await self._cancel_active_job(job_id, "已取消")
            except Exception as err:
                finished = await self._fail_job(job_id, err)
        except asyncio.CancelledError:
            cancel_event.set()
            finished = await self._cancel_active_job(job_id, "服务停止，可点击续传或重试")
            raise
        finally:
            self._publish_job_finished(job_id, finished)

        if finished:
            self.events.emit_log(
                "INFO",
                f"任务结束 [{finished['status']}]: 总计 {finished['total_items']}，"
                f"完成 {finished['done_items']}，已上传 {finished['uploaded_items']}，"
                f"跳过 {finished['skipped_items']}，失败 {finished['failed_items']}",
                job_id=job_id,
            )

    async def _execute_job(
        self, job_id: int, job: Dict[str, Any], cancel_event: asyncio.Event,
    ) -> Optional[Dict[str, Any]]:
        settings = await self.repo.get_settings()
        kind = job["kind"]
        params = job.get("params") or {}

        resume_mode = params.get("resume_mode")
        update_targets = None
        if kind in {"auto_update", "check_updates"} and resume_mode != "items":
            update_targets = await self._update_check_targets(params)
        needs_ph_cookie, needs_xh_cookie, needs_xh_ctx = await self._job_site_requirements(
            kind, params, job_id=job_id, update_targets=update_targets,
        )
        scan_error_prefix = "扫描未完成：" if resume_mode == "rescan" else ""

        # Validate required site cookie(s) before network work
        try:
            if needs_ph_cookie:
                checked_settings = await until_stopped(
                    self._ensure_valid_cookie(
                        settings, job_id,
                        notify_on_failure=(kind == "auto_update" and job.get("trigger") == "schedule"),
                        cancel_event=cancel_event,
                    ), cancel_event,
                )
                if checked_settings is None:
                    return await self._commit_job(
                        job_id, "failed", scan_error_prefix + self._last_cookie_message, cancel_requested=cancel_event.is_set,
                    )
                settings = checked_settings

            if needs_xh_cookie:
                checked_xh = await until_stopped(
                    self._ensure_valid_xh_cookie(settings, job_id, cancel_event=cancel_event), cancel_event,
                )
                if checked_xh is None:
                    return await self._commit_job(
                        job_id, "failed", scan_error_prefix + self._last_xh_cookie_message, cancel_requested=cancel_event.is_set,
                    )
                settings = checked_xh
            elif (
                needs_xh_ctx
                and bool(params.get("subscribe_creator", False))
                and not settings.xh_cookie.strip()
                and settings.xh_username.strip()
                and settings.xh_password.strip()
            ):
                # Best-effort login refresh for xHamster auto-subscribe; never block public downloads if login fails.
                checked_xh = await until_stopped(
                    self._ensure_valid_xh_cookie(settings, job_id, cancel_event=cancel_event), cancel_event,
                )
                if checked_xh is not None:
                    settings = checked_xh
                else:
                    self.events.emit_log(
                        "WARNING",
                        "[xHamster Cookie] 自动登录未成功，将继续公开下载但跳过自动订阅。",
                        job_id=job_id,
                    )
        except StopRequested:
            return await self._cancel_active_job(job_id, "已取消")

        async with contextlib.AsyncExitStack() as stack:
            ctx = await stack.enter_async_context(
                TaskHttpContext(
                    site="pornhub",
                    cookie_str=settings.ph_cookie,
                    proxy_url=settings.normalized_proxy,
                    concurrency=settings.max_concurrent_video_details,
                    timeout=settings.request_timeout,
                    max_retries=settings.max_retries_page_fetch,
                    retry_delay_base=settings.retry_delay_base,
                    retry_delay_max=settings.retry_delay_max,
                    cancel_event=cancel_event,
                    on_log=lambda lvl, msg: self.events.emit_log(lvl, msg, job_id=job_id),
                )
            )
            if needs_xh_ctx:
                self._current_xh_ctx = await stack.enter_async_context(
                    TaskHttpContext(
                        site="xhamster",
                        cookie_str=settings.xh_cookie,
                        proxy_url=settings.normalized_proxy,
                        concurrency=settings.max_concurrent_video_details,
                        timeout=settings.request_timeout,
                        max_retries=settings.max_retries_page_fetch,
                        retry_delay_base=settings.retry_delay_base,
                        retry_delay_max=settings.retry_delay_max,
                        cancel_event=cancel_event,
                        on_log=lambda lvl, msg: self.events.emit_log(lvl, msg, job_id=job_id),
                    )
                )
            try:
                if resume_mode == "items":
                    await self._exec_resume_job_items(job_id, params, settings, ctx)
                elif kind == "manual_target":
                    await self._exec_manual_target(job_id, params, settings, ctx)
                elif kind == "manual_urls":
                    await self._exec_manual_urls(job_id, params, settings, ctx)
                elif kind in {"auto_update", "check_updates"}:
                    await self._exec_update_check(
                        job_id,
                        params,
                        settings,
                        ctx,
                        auto_download=(kind == "auto_update"),
                        targets=update_targets,
                    )
                elif kind == "baseline_sync":
                    await self._exec_baseline_sync(job_id, params, settings, ctx)
                elif kind == "enrich_metadata":
                    await self._exec_enrich_metadata(job_id, params, settings, ctx)
                elif kind == "retry_items":
                    if resume_mode != "rescan" or not await self.repo.list_job_items(job_id):
                        await self._exec_retry_items(job_id, params, settings, ctx)
                elif kind == "resume_temp":
                    await self._exec_resume_temp(job_id, params, settings, ctx)
                else:
                    return await self._commit_job(job_id, "failed", f"未知任务类型: {kind}", cancel_requested=cancel_event.is_set)
            finally:
                self._current_xh_ctx = None

        final_job = (
            await self.repo.recalculate_job_counts(job_id)
            if not cancel_event.is_set() and job_uses_item_counts(job)
            else await self.repo.get_job(job_id)
        )
        if final_job is None:
            return None
        if final_job["status"] in {"scanning", "running"}:
            message = final_job["error_message"]
            if self._current_halt_reason:
                final_status = "partial_failed"
                message = message or self._current_halt_reason
            elif cancel_event.is_set():
                final_status = "cancelled"
                if job_scan_incomplete(final_job) and "扫描未完成" not in message:
                    message = f"扫描未完成，{message or '已取消'}"
            elif int(final_job.get("failed_items") or 0) > 0 or message.strip():
                final_status = "partial_failed"
            else:
                final_status = "completed"
            final_job = await self._commit_job(
                job_id, final_status, message, cancel_items=cancel_event.is_set(), cancel_requested=cancel_event.is_set,
            )
        return final_job

    # ------------------------------------------------------------------
    # Pipeline: Streaming Pre-Parse -> Adaptive Download -> Multi-Worker Upload
    # ------------------------------------------------------------------
    async def _run_download_upload_pipeline(
        self,
        job_id: int,
        item_ids: List[int],
        settings: RuntimeSettings,
        ctx: TaskHttpContext,
        *,
        auto_upload: bool,
        redownload: bool = False,
        preferred_qualities: Optional[Set[str]] = None,
        item_preferred_qualities: Optional[Dict[int, Optional[Set[str]]]] = None,
        allow_reparse_retry: bool = True,
        parse_specs: Optional[Dict[int, _PendingParseSpec]] = None,
        include_keywords: Optional[Set[str]] = None,
        exclude_keywords: Optional[Set[str]] = None,
        on_detail_parsed: Optional[Callable[[VideoDetail], Awaitable[None]]] = None,
        require_detail_for_skipped: bool = False,
        uploader_display_names: Optional[Dict[str, str]] = None,
    ) -> Tuple[Dict[str, int], Dict[str, List[str]]]:
        """Stream pre-parse, byte-adaptive downloads, and multi-worker zero-wait uploads."""
        uploaded_by_uploader: Dict[str, int] = defaultdict(int)
        failed_urls_by_uploader: Dict[str, List[str]] = defaultdict(list)
        item_display_names: Dict[int, str] = {}
        known_display_names: Dict[str, str] = {}
        for raw_k, raw_v in (uploader_display_names or {}).items():
            ck = str(raw_k or "").strip().lower()
            cv = str(raw_v or "").strip()
            if ck and cv:
                known_display_names[ck] = cv

        def _resolve_item_display_name(iid: int, uploader_name: str) -> str:
            return (
                item_display_names.get(iid)
                or known_display_names.get(str(uploader_name or "").strip().lower())
                or ""
            )

        def _record_failed_url(folder: str, page_url: str) -> None:
            if page_url and page_url not in failed_urls_by_uploader[folder]:
                failed_urls_by_uploader[folder].append(page_url)

        def _resolve_item_qualities(iid: int) -> Optional[Set[str]]:
            if item_preferred_qualities is not None and iid in item_preferred_qualities:
                return item_preferred_qualities[iid]
            return preferred_qualities

        if not item_ids or ctx.cancel_event.is_set():
            return dict(uploaded_by_uploader), dict(failed_urls_by_uploader)

        running_job = await self.repo.update_job(job_id, status="running")
        if running_job and not ctx.cancel_event.is_set():
            self.events.broadcast("job_updated", running_job)

        disk_budget = DownloadDiskBudget(self.env.temp_dir, int(settings.min_free_disk_gb * 1024 ** 3))
        dl_slots = max(1, int(settings.max_concurrent_downloads))
        total_hls_slots = min(32, max(16, dl_slots * 6))
        total_mp4_range_slots = min(20, max(4, dl_slots * 4))
        hls_segment_semaphore = asyncio.Semaphore(total_hls_slots)
        mp4_range_semaphore = asyncio.Semaphore(total_mp4_range_slots)
        hls_memory_budget = HlsMemoryBudget(HLS_JOB_BUFFER_BYTES, http_slots=total_hls_slots, writers=dl_slots)
        per_video_hls_workers = min(12, total_hls_slots)
        conn_per_host = max(24, min(64, max(total_hls_slots, total_mp4_range_slots) + dl_slots * 2 + 4))
        conn_total = max(48, conn_per_host * 2)
        upload_worker_count = max(1, int(getattr(settings, "upload_workers", 2))) if auto_upload else 0
        scheduler = AdaptiveDiskScheduler(
            self.env.resolved_data_dir,
            disk_budget,
            max_downloads=max(1, settings.max_concurrent_downloads),
            max_uploads=max(1, upload_worker_count),
            min_free_disk_gb=settings.min_free_disk_gb,
            max_pending_upload_files=settings.max_pending_upload_files,
            disk_usage_fn=lambda p: shutil.disk_usage(p),
            telemetry_ttl=0.5,
            on_status=lambda snap: None if ctx.cancel_event.is_set() else self.events.emit_scheduler_status(job_id, snap),
        )
        upload_pool = SmartUploadPool(
            scheduler,
            batch_trigger_size=max(1, int(settings.upload_batch_size)),
            chunk_size=max(1, int(settings.rclone_transfers)),
            allow_small_micro_batch=True,
        )
        raw_budget_override = str(
            getattr(self.env, "upload_buffer_budget_mb", "")
            or os.environ.get("PHDL_UPLOAD_BUFFER_BUDGET_MB", "")
        ).strip()
        detected_memory_bytes = detect_available_memory_bytes()
        upload_budget_bytes = resolve_upload_buffer_budget(
            override=raw_budget_override or None,
            memory_bytes=detected_memory_bytes,
        )
        upload_session_cache = UploadSessionCache(
            cancel_event=ctx.cancel_event,
            budget=UploadBudget(
                max(upload_worker_count, settings.rclone_transfers),
                max_bytes=upload_budget_bytes,
            ),
        )
        configured_remote_chain: List[str] = []
        if auto_upload:
            budget_mib = upload_budget_bytes // (1024 * 1024)
            if parse_upload_buffer_budget_override(raw_budget_override) is not None:
                budget_source = "环境变量覆盖"
            elif detected_memory_bytes:
                budget_source = f"按 {detected_memory_bytes / (1024 ** 3):.1f} GiB 内存自动适配"
            else:
                budget_source = "默认保守值"
            self.events.emit_log(
                "INFO",
                f"[上传策略] 缓冲预算 {budget_mib} MiB（{budget_source}），上传并发 {upload_worker_count}",
                job_id=job_id,
            )
            configured_remote_chain, skipped_remotes = self._prepare_rclone_chain_for_job(settings)
            if skipped_remotes:
                remaining_remotes = [r for r in configured_remote_chain if r not in skipped_remotes]
                self.events.emit_log(
                    "INFO",
                    f"[上传策略] 已跳过冷却中的限额网盘 ({', '.join(skipped_remotes)})，"
                    f"本次优先使用: {', '.join(remaining_remotes)}",
                    job_id=job_id,
                )
        scheduler.emit_status(force=True)

        refresh_lock = asyncio.Lock()
        last_refresh_at = 0.0

        async def _refresh_job_progress(force: bool = False) -> None:
            nonlocal last_refresh_at
            async with refresh_lock:
                now = time.monotonic()
                if not force and (ctx.cancel_event.is_set() or now - last_refresh_at < 0.25):
                    return
                last_refresh_at = now
                refreshed = await self.repo.recalculate_job_counts(job_id, only_changed=True)
                if refreshed and not ctx.cancel_event.is_set():
                    self.events.broadcast("job_updated", refreshed)

        def _emit_item_updated(item: Optional[Dict[str, Any]]) -> None:
            if item and not ctx.cancel_event.is_set():
                self.events.broadcast("item_updated", item)

        async def _wake_cancelled_pipeline() -> None:
            await ctx.cancel_event.wait()
            self.events.clear_job_progress(job_id)
            await asyncio.gather(upload_pool.notify_cancel(), scheduler.notify_changed())

        async def _mark_entries_cancelled(entries: List[UploadQueuedItem]) -> None:
            if not entries:
                return
            halted = bool(self._current_halt_reason)
            cancel_reason = (
                "因触发网盘限额已暂停，保留本地文件"
                if halted
                else "上传已取消，保留本地文件"
            )
            await self.repo.cancel_job_uploads(job_id, (entry.item_id for entry in entries), cancel_reason)
            level, label = ("WARNING", "上传暂停") if halted else ("INFO", "上传已取消")
            for entry in entries:
                self.events.clear_item_progress(entry.item_id)
                self.events.emit_log(level, f"[{label}] {entry.local_path.name}: {cancel_reason}", job_id=job_id)

        async def _upload_chunk(chunk: List[UploadQueuedItem]) -> None:
            if not chunk:
                return
            uploader_folder = chunk[0].uploader_folder
            download_dir = chunk[0].download_dir
            chunk_site = normalize_site(chunk[0].site)
            vk_to_entry = {e.viewkey: e for e in chunk}
            chunk_bytes = sum(e.file_size for e in chunk)
            primary_remote = (settings.rclone_remote or "pikpak").strip().rstrip(":")
            remote_chain = configured_remote_chain or self._effective_rclone_chain(settings)

            active_upload_started: Optional[float] = None
            entry_started_at: Dict[str, float] = {}
            upload_active = True
            commit_lock = asyncio.Lock()
            committed_vks: Set[str] = set()
            released_count = 0
            released_bytes = 0

            def _on_upload_progress(vk: str, sent: int, total: int, speed: float, phase: str) -> None:
                nonlocal active_upload_started
                if not upload_active or ctx.cancel_event.is_set() or vk in committed_vks:
                    return
                if phase != "queued":
                    now_ts = time.monotonic()
                    if active_upload_started is None:
                        active_upload_started = now_ts
                    entry_started_at.setdefault(vk, now_ts)
                entry = vk_to_entry.get(vk)
                if entry is not None:
                    self.events.emit_item_progress(
                        job_id,
                        entry.item_id,
                        sent,
                        total if total > 0 else entry.file_size,
                        speed,
                        phase=phase,
                    )

            def _halt_for_all_remotes_exhausted(fatal_limit: str) -> None:
                if ctx.cancel_event.is_set():
                    return
                if not self._current_halt_reason:
                    halt_msg = (
                        f"所有配置的网盘（{', '.join(remote_chain)}）均已达到上传/空间限额（{fatal_limit}）"
                        if len(remote_chain) > 1
                        else fatal_limit
                    )
                    self._current_halt_reason = halt_msg
                    self.events.emit_log(
                        "ERROR",
                        f"检测到网盘上传硬性限制（{halt_msg}），已自动暂停当前任务剩余下载与上传，本地已下载文件均已保留。",
                        job_id=job_id,
                    )
                self._begin_cancelling_job(job_id, ctx.cancel_event)
                self.events.broadcast("overview_changed", {})

            await scheduler.on_upload_started()
            try:
                for entry in chunk:
                    if ctx.cancel_event.is_set():
                        await _mark_entries_cancelled(chunk)
                        return
                    it = await self.repo.update_job_item(entry.item_id, status="uploading")
                    if ctx.cancel_event.is_set():
                        continue
                    _emit_item_updated(it)
                    self.events.emit_item_progress(
                        job_id,
                        entry.item_id,
                        0,
                        entry.file_size,
                        0.0,
                        phase="uploading",
                    )

                remote_names_map: Dict[str, str] = {}
                for entry in chunk:
                    dated_name = format_remote_video_filename(entry.local_path.name, entry.published_at)
                    if dated_name and dated_name != entry.local_path.name:
                        remote_names_map[entry.viewkey] = dated_name

                remaining_entries: List[UploadQueuedItem] = list(chunk)
                tried_remotes: Set[str] = set()

                while remaining_entries and not ctx.cancel_event.is_set():
                    active_remote = self._pick_upload_remote(settings, exclude=tried_remotes)
                    if active_remote is None:
                        fallback_reason = next(
                            (
                                reason
                                for r in remote_chain
                                for (_, reason) in [self._remote_cooldowns.get(r.lower(), (0.0, ""))]
                                if reason
                            ),
                            "已达到网盘上传或空间限额",
                        )
                        _halt_for_all_remotes_exhausted(fallback_reason)
                        break

                    tried_remotes.add(active_remote.lower())
                    effective_settings = (
                        settings
                        if active_remote.lower() == primary_remote.lower()
                        else settings.model_copy(update={"rclone_remote": active_remote})
                    )
                    remote_target = build_remote_dir(effective_settings, uploader_folder, site=chunk_site)
                    files_map = {e.viewkey: e.local_path for e in remaining_entries}
                    batch_remote_names = {
                        e.viewkey: remote_names_map[e.viewkey]
                        for e in remaining_entries
                        if e.viewkey in remote_names_map
                    }

                    if len(remaining_entries) == 1:
                        one = remaining_entries[0]
                        size_mb = one.file_size / (1024 * 1024)
                        size_tag = f" ({size_mb:.1f} MB)" if one.file_size > 0 else ""
                        remote_label = batch_remote_names.get(one.viewkey) or one.local_path.name
                        self.events.emit_log(
                            "INFO",
                            f"[上传] 开始上传至 {remote_target}: {remote_label}{size_tag}",
                            job_id=job_id,
                        )
                    else:
                        self.events.emit_log(
                            "INFO",
                            f"[上传] 开始向 {remote_target} 并行上传 {len(remaining_entries)} 个视频...",
                            job_id=job_id,
                        )

                    upload_started = time.monotonic()
                    active_upload_started = None
                    entry_started_at.clear()

                    async def _commit_verified_entry(
                        entry: UploadQueuedItem,
                        snapshot: Any,
                        verified_remote_path: str,
                        up_remote_dir: str,
                        *,
                        streamed: bool = False,
                        single_in_batch: bool = False,
                    ) -> bool:
                        nonlocal released_count, released_bytes
                        async with commit_lock:
                            if entry.viewkey in committed_vks:
                                return True
                            if (
                                snapshot is None
                                or ctx.cancel_event.is_set()
                                or file_snapshot(entry.local_path) != snapshot
                                or not await self.repo.record_verified_upload(
                                    entry.viewkey,
                                    str(entry.local_path),
                                    verified_remote_path,
                                    item_id=entry.item_id,
                                )
                            ):
                                return False
                            committed_vks.add(entry.viewkey)

                        self.events.stop_item_upload_speed(entry.item_id)
                        local_path = str(entry.local_path)
                        removed_local = False
                        if not ctx.cancel_event.is_set() and await _await_file_io(asyncio.create_task(asyncio.to_thread(
                            delete_verified_source, entry.local_path, snapshot
                        ))):
                            await self.repo.clear_uploaded_local_path(entry.viewkey, local_path)
                            removed_local = True
                        elif not ctx.cancel_event.is_set():
                            self.events.emit_log(
                                "WARNING",
                                f"[上传] 本地副本未移除: {entry.local_path.name}",
                                job_id=job_id,
                            )
                        it = (
                            await self.repo.update_job_item(entry.item_id, local_path="")
                            if removed_local else await self.repo.get_job_item(entry.item_id)
                        )
                        self.events.clear_item_progress(entry.item_id)
                        _emit_item_updated(it)
                        async with commit_lock:
                            uploaded_by_uploader[uploader_folder] += 1
                            if streamed:
                                released_count += 1
                                released_bytes += entry.file_size
                        if streamed:
                            await scheduler.on_upload_item_released(entry.file_size)
                            await _refresh_job_progress()
                        cleanup_note = "，已删除本地文件" if removed_local else "，保留本地副本"
                        item_elapsed = max(
                            0.0,
                            time.monotonic() - entry_started_at.get(entry.viewkey, active_upload_started or upload_started),
                        )
                        speed_note = ""
                        if item_elapsed > 0.1 and entry.file_size > 0 and (single_in_batch or streamed):
                            speed_mb_s = (entry.file_size / (1024 * 1024)) / item_elapsed
                            speed_note = f", {speed_mb_s:.1f} MB/s"
                        remote_display_name = batch_remote_names.get(entry.viewkey) or entry.local_path.name
                        self.events.emit_log(
                            "INFO",
                            f"[上传成功] {remote_display_name} -> {up_remote_dir} "
                            f"(耗时 {item_elapsed:.1f}s{speed_note}{cleanup_note})",
                            job_id=job_id,
                        )
                        return True

                    async def _on_file_verified(
                        vk_done: str,
                        snapshot_done: Any,
                        remote_path_done: str,
                        remote_dir_done: str,
                    ) -> None:
                        entry_done = vk_to_entry.get(vk_done)
                        if entry_done is None:
                            return
                        await _commit_verified_entry(
                            entry_done,
                            snapshot_done,
                            remote_path_done,
                            remote_dir_done,
                            streamed=True,
                            single_in_batch=(len(remaining_entries) == 1),
                        )

                    up_res = await _invoke_upload_file_batch(
                        download_dir=download_dir,
                        uploader_folder=uploader_folder,
                        files_by_viewkey=files_map,
                        settings=effective_settings,
                        cancel_event=ctx.cancel_event,
                        session_cache=upload_session_cache,
                        on_progress=_on_upload_progress,
                        on_file_verified=_on_file_verified,
                        remote_names_by_viewkey=batch_remote_names or None,
                        site=chunk_site,
                    )
                    if ctx.cancel_event.is_set():
                        remaining_entries = [e for e in remaining_entries if e.viewkey not in committed_vks]
                        break
                    for entry in remaining_entries:
                        self.events.stop_item_upload_speed(entry.item_id)
                    uploaded_set = set(up_res.uploaded_viewkeys)
                    next_remaining: List[UploadQueuedItem] = []

                    for entry in remaining_entries:
                        if entry.viewkey in committed_vks:
                            continue
                        snapshot = up_res.verified_sources.get(entry.viewkey)
                        local_rel = entry.local_path.relative_to(download_dir).as_posix()
                        custom_remote_name = batch_remote_names.get(entry.viewkey)
                        if custom_remote_name:
                            parent_rel = Path(local_rel).parent.as_posix()
                            fallback_remote_rel = (
                                f"{parent_rel}/{custom_remote_name}"
                                if parent_rel not in {"", "."}
                                else custom_remote_name
                            )
                        else:
                            fallback_remote_rel = local_rel
                        verified_remote_path = (
                            (getattr(up_res, "remote_paths", None) or {}).get(entry.viewkey)
                            or f"{up_res.remote_dir}/{fallback_remote_rel}"
                        )
                        if entry.viewkey in uploaded_set and await _commit_verified_entry(
                            entry,
                            snapshot,
                            verified_remote_path,
                            up_res.remote_dir,
                            streamed=False,
                            single_in_batch=(len(remaining_entries) == 1),
                        ):
                            continue
                        next_remaining.append(entry)

                    if not next_remaining:
                        remaining_entries = []
                        break

                    if ctx.cancel_event.is_set():
                        remaining_entries = next_remaining
                        break

                    fatal_limit = str(getattr(up_res, "fatal_limit_error", "") or "").strip()
                    if fatal_limit and not ctx.cancel_event.is_set():
                        newly_exhausted = self._mark_remote_exhausted(active_remote, fatal_limit)
                        next_remote = self._pick_upload_remote(
                            settings,
                            exclude=tried_remotes,
                            advance_cursor=False,
                        )
                        if next_remote is not None:
                            if newly_exhausted:
                                self.events.emit_log(
                                    "WARNING",
                                    f"[上传切换] 网盘 {active_remote} 触发限额（{fatal_limit}），"
                                    f"已自动切换至备用网盘 {next_remote} 继续上传",
                                    job_id=job_id,
                                )
                            else:
                                label = (
                                    next_remaining[0].local_path.name
                                    if len(next_remaining) == 1
                                    else f"{len(next_remaining)} 个视频"
                                )
                                self.events.emit_log(
                                    "INFO",
                                    f"[上传切换] {label} 将改用备用网盘 {next_remote} 重试上传",
                                    job_id=job_id,
                                )
                            for entry in next_remaining:
                                self.events.emit_item_progress(
                                    job_id,
                                    entry.item_id,
                                    0,
                                    entry.file_size,
                                    0.0,
                                    phase="uploading",
                                )
                            remaining_entries = next_remaining
                            continue

                    err_txt = up_res.error or "未能确认上传结果"
                    remaining_entries = []
                    for idx, entry in enumerate(next_remaining):
                        if ctx.cancel_event.is_set():
                            remaining_entries = next_remaining[idx:]
                            break
                        it = await self.repo.update_job_item(
                            entry.item_id,
                            status="failed",
                            error_message=f"上传失败: {err_txt}",
                        )
                        self.events.clear_item_progress(entry.item_id)
                        _emit_item_updated(it)
                        _record_failed_url(uploader_folder, entry.page_url)
                        self.events.emit_log(
                            "WARNING",
                            f"[{'上传暂停' if fatal_limit else '上传失败'}] {entry.local_path.name}: {err_txt}",
                            job_id=job_id,
                        )
                    if fatal_limit and not ctx.cancel_event.is_set():
                        _halt_for_all_remotes_exhausted(fatal_limit)
                    break

                await _mark_entries_cancelled(remaining_entries)
            finally:
                upload_active = False
                for entry in chunk:
                    self.events.clear_item_progress(entry.item_id)
                # Release remaining disk backpressure for entries not already streamed out.
                await scheduler.on_upload_finished(
                    max(0, len(chunk) - released_count),
                    max(0, chunk_bytes - released_bytes),
                )

            await _refresh_job_progress()

        async def _upload_worker() -> None:
            try:
                while not ctx.cancel_event.is_set():
                    chunk = await upload_pool.take_next_chunk(ctx.cancel_event)
                    if chunk is None:
                        return
                    await _upload_chunk(chunk)
            except Exception:
                ctx.cancel_event.set()
                raise

        async def _enqueue_for_upload(
            *,
            item_id: int,
            viewkey: str,
            uploader_folder: str,
            download_dir: Path,
            local_path: Path,
            page_url: str,
            file_size: int,
            published_at: str = "",
            site: str = "pornhub",
        ) -> None:
            size = int(file_size or 0)
            if size <= 0:
                with contextlib.suppress(OSError):
                    size = local_path.stat().st_size
            entry = UploadQueuedItem(
                item_id=item_id,
                viewkey=viewkey,
                uploader_folder=uploader_folder,
                download_dir=download_dir,
                local_path=local_path,
                page_url=page_url,
                file_size=size,
                published_at=(published_at or "").strip(),
                site=normalize_site(site),
            )
            if await scheduler.acquire_pending_capacity(
                ctx.cancel_event, upload_pool.request_flush_nowait, size_bytes=size,
            ):
                enqueued = False
                try:
                    enqueued = await upload_pool.put(entry, cancel_event=ctx.cancel_event)
                    if enqueued:
                        return
                finally:
                    if not enqueued:
                        await scheduler.on_upload_discarded(1, size)
            await _mark_entries_cancelled([entry])

        upload_tasks: List[asyncio.Task] = []
        if auto_upload:
            upload_tasks = [
                asyncio.create_task(_upload_worker(), name=f"phdl-upload-{job_id}-{idx + 1}")
                for idx in range(upload_worker_count)
            ]

        async def _download_items_pass(
            target_item_ids: List[int],
            pass_num: int,
            pass_parse_specs: Optional[Dict[int, _PendingParseSpec]] = None,
        ) -> List[int]:
            pass_failed: List[int] = []
            if ctx.cancel_event.is_set():
                return pass_failed

            def _cleanup_stale_temp_path(partial_path: Path) -> bool:
                if partial_path.name.endswith(".mp4.tmp") and partial_path.is_file():
                    with contextlib.suppress(OSError):
                        partial_path.unlink(missing_ok=True)
                        remove_download_checkpoint(partial_path)
                        return True
                elif partial_path.name.endswith(".hls") and partial_path.is_dir():
                    with contextlib.suppress(OSError):
                        shutil.rmtree(partial_path, ignore_errors=True)
                        return True
                return False

            active_target_ids = list(target_item_ids)
            active_parse_specs: Dict[int, _PendingParseSpec] = dict(pass_parse_specs) if pass_parse_specs else {}

            async def _filter_download_items(ids: List[int]) -> List[int]:
                # Release the complete item and ledger rows before the long-lived download phase.
                items_by_id = await self.repo.get_job_items_by_ids(ids)
                candidate_vkeys: List[str] = []
                item_vkey_map: Dict[int, str] = {}
                for iid in ids:
                    row = items_by_id.get(iid)
                    if not row:
                        continue
                    vk = str(row.get("viewkey") or "").strip()
                    if not vk:
                        spec_i = active_parse_specs.get(iid)
                        vk = extract_viewkey_from_url(spec_i.page_url if spec_i else row.get("page_url")) or ""
                    if vk:
                        item_vkey_map[iid] = vk
                        candidate_vkeys.append(vk)

                ledgers_by_vkey: Dict[str, Dict[str, Any]] = {}
                if candidate_vkeys:
                    for vrow in await self.repo.get_videos_by_viewkeys(candidate_vkeys):
                        vk_val = str(vrow.get("viewkey") or "").strip()
                        if vk_val:
                            ledgers_by_vkey[vk_val] = vrow

                skip_updates: List[Tuple[int, str, str]] = []
                cleaned_temp_names: List[str] = []
                remaining_ids: List[int] = []

                for iid in ids:
                    if ctx.cancel_event.is_set():
                        return []
                    row = items_by_id.get(iid)
                    vk = item_vkey_map.get(iid, "")
                    ledger = ledgers_by_vkey.get(vk) if vk else None
                    if row and ledger and normalize_site(ledger.get("site")) != _item_site(row):
                        ledger = None
                    requested = _resolve_item_qualities(iid)
                    item_quality = normalized_quality((row or {}).get("quality") or "")

                    if row and _uploaded_ledger_satisfies_request(ledger, requested, item_quality=item_quality):
                        temp_path_val = str(row.get("temp_path") or "")
                        cleaned_stale = False
                        if temp_path_val:
                            partial_path = Path(temp_path_val)
                            if not partial_path.is_symlink() and is_within_directory(partial_path, self.env.temp_dir):
                                cleaned_stale = await asyncio.to_thread(_cleanup_stale_temp_path, partial_path)
                                if cleaned_stale:
                                    cleaned_temp_names.append(partial_path.name)
                        skip_updates.append((
                            iid,
                            "" if cleaned_stale else temp_path_val,
                            "已在云端上传记录中，跳过（已清理残留临时文件）" if cleaned_stale else "已在云端上传记录中，跳过",
                        ))
                        active_parse_specs.pop(iid, None)
                        continue

                    if (
                        row
                        and iid in active_parse_specs
                        and ledger
                        and ledger.get("status") == "downloaded"
                        and ledger.get("local_path")
                        and _ledger_quality_satisfies_request(ledger, requested, item_quality=item_quality)
                    ):
                        existing_local = await asyncio.to_thread(
                            self._existing_local_file,
                            ledger["local_path"],
                            settings.min_file_size_bytes,
                            ledger.get("file_size") or None,
                        )
                        if existing_local is not None:
                            active_parse_specs.pop(iid, None)

                    remaining_ids.append(iid)

                if skip_updates and not ctx.cancel_event.is_set():
                    await self.repo.bulk_skip_job_items(job_id, skip_updates)
                    for cname in cleaned_temp_names:
                        self.events.emit_log(
                            "INFO",
                            f"已在云端上传记录中，已自动清理残留临时文件: {cname}",
                            job_id=job_id,
                        )
                    self.events.emit_log(
                        "INFO",
                        f"已快速跳过 {len(skip_updates)} 个云端已上传视频（免重复详情页解析）",
                        job_id=job_id,
                    )
                    self.events.broadcast("job_items_changed", {"job_id": job_id})
                    if cleaned_temp_names:
                        self.events.broadcast("overview_changed", {})
                    await _refresh_job_progress()
                return remaining_ids

            if not redownload and not require_detail_for_skipped and active_target_ids:
                active_target_ids = await _filter_download_items(active_target_ids)
                if not active_target_ids:
                    await _refresh_job_progress(force=True)
                    return pass_failed

            read_timeout = max(10.0, min(float(settings.request_timeout or 30.0), 30.0))
            connect_timeout = min(read_timeout, 20.0)
            timeout = aiohttp.ClientTimeout(
                total=None, connect=connect_timeout, sock_connect=connect_timeout, sock_read=read_timeout,
            )
            if not active_parse_specs:
                await self._release_idle_http_sessions(ctx)
            connector, _ = create_aiohttp_connector(
                settings.normalized_proxy,
                limit=conn_total,
                limit_per_host=conn_per_host,
                keepalive_timeout=45.0,
                ttl_dns_cache=300,
            )

            async with aiohttp.ClientSession(
                timeout=timeout,
                connector=connector,
                read_bufsize=1024 * 1024,
                cookie_jar=aiohttp.DummyCookieJar(),
            ) as dl_session:
                async def _dl_one(item_id: int) -> None:
                    if ctx.cancel_event.is_set():
                        return

                    item = await self.repo.get_job_item(item_id)
                    if not item or ctx.cancel_event.is_set():
                        return

                    vkey = item["viewkey"]
                    item_site = _item_site(item)
                    site_ctx = self._ctx_for_site(ctx, item_site)
                    site_cookie = settings.xh_cookie if item_site == "xhamster" else settings.ph_cookie
                    uploader_folder = _target_folder_name(
                        item["uploader"], item["target_type"], site=item_site, page_url=item.get("page_url")
                    )
                    dl_dir = (
                        (self.env.downloads_dir / "xHamster" / uploader_folder)
                        if item_site == "xhamster"
                        else (self.env.downloads_dir / uploader_folder)
                    )
                    tmp_dir = (
                        (self.env.temp_dir / "xHamster" / uploader_folder)
                        if item_site == "xhamster"
                        else (self.env.temp_dir / uploader_folder)
                    )
                    partial_path = Path(item["temp_path"]) if item.get("temp_path") else None
                    video_format = item.get("video_format") or ""
                    if partial_path is not None and video_format and (
                        partial_path.name.endswith(".hls") != (video_format == "hls")
                    ):
                        # Never feed a checkpoint from the previous engine to the new one.
                        partial_path = None
                        await self.repo.update_job_item(item_id, temp_path="", bytes_downloaded=0, bytes_total=0)
                    if partial_path is not None and not partial_path.is_symlink() and is_within_directory(partial_path, self.env.temp_dir):
                        tmp_dir = partial_path.parent
                    else:
                        partial_path = None
                    if not is_within_directory(dl_dir, self.env.downloads_dir) or not is_within_directory(tmp_dir, self.env.temp_dir):
                        it = await self.repo.update_job_item(item_id, status="failed", error_message="文件目录超出允许范围")
                        _emit_item_updated(it)
                        await _refresh_job_progress()
                        return
                    will_upload = auto_upload and item.get("upload_requested") != 0
                    requested = _resolve_item_qualities(item_id)
                    ledger = await self.repo.get_video(vkey) if vkey else None
                    if ledger and normalize_site(ledger.get("site")) != item_site:
                        reason = "视频标识与另一站点的记录冲突，已保留原记录"
                        self.events.emit_log("WARNING", f"{vkey}: {reason}", job_id=job_id)
                        _emit_item_updated(await self.repo.update_job_item(item_id, status="failed", error_message=reason))
                        return
                    if redownload:
                        ledger = None
                    if ctx.cancel_event.is_set():
                        return
                    quality = normalized_quality(item["quality"])
                    saved_quality = normalized_quality(ledger["quality"]) if ledger else ""
                    quality_matches = (
                        saved_quality == quality if quality else not requested or saved_quality in requested
                    )

                    if ledger and ledger["status"] == "uploaded" and (not requested or quality_matches):
                        cleaned_stale = await asyncio.to_thread(_cleanup_stale_temp_path, partial_path) if partial_path is not None else False
                        it = await self.repo.update_job_item(
                            item_id,
                            status="skipped",
                            temp_path="" if cleaned_stale else item.get("temp_path") or "",
                            error_message="已在云端上传记录中，跳过（已清理残留临时文件）" if cleaned_stale else "已在云端上传记录中，跳过",
                        )
                        _emit_item_updated(it)
                        if cleaned_stale:
                            self.events.emit_log(
                                "INFO",
                                f"已在云端上传记录中，已自动清理残留临时文件: {partial_path.name}",
                                job_id=job_id,
                            )
                            self.events.broadcast("overview_changed", {})
                        await _refresh_job_progress()
                        return

                    local_file = None
                    if vkey and item.get("local_path"):
                        local_file = await asyncio.to_thread(
                            self._existing_local_file, item["local_path"], settings.min_file_size_bytes,
                            item.get("bytes_total") or (ledger or {}).get("file_size") or None,
                        )
                    own_local_file = local_file is not None
                    local_quality = item["quality"]
                    if (
                        local_file is None and ledger and ledger["status"] == "downloaded" and quality_matches
                        and ledger["local_path"] and ledger["local_path"] != item.get("local_path")
                    ):
                        local_file = await asyncio.to_thread(
                            self._existing_local_file, ledger["local_path"], settings.min_file_size_bytes,
                            ledger["file_size"] or None,
                        )
                        local_quality = ledger["quality"]

                    if ctx.cancel_event.is_set():
                        return
                    if local_file is not None:
                        existing_local, existing_size = local_file
                        completed_here = will_upload or own_local_file
                        pub_date = str(item.get("published_at") or (ledger or {}).get("published_at") or "").strip()
                        dur_sec = int(item.get("duration_seconds") or (ledger or {}).get("duration_seconds") or 0)
                        local_metadata = {
                            "title": item["title"],
                            "uploader": item["uploader"],
                            "uploader_display_name": _resolve_item_display_name(item_id, item["uploader"]),
                            "target_type": item["target_type"],
                            "quality": local_quality,
                            "video_page_url": item["page_url"],
                        } if own_local_file else {}
                        await self.repo.upsert_video(
                            vkey,
                            site=item_site,
                            status="downloaded",
                            local_path=str(existing_local),
                            file_size=existing_size,
                            force_status=own_local_file,
                            upload_requested=will_upload if completed_here else None,
                            published_at=pub_date,
                            duration_seconds=dur_sec,
                            **local_metadata,
                        )
                        it = await self.repo.update_job_item(
                            item_id,
                            status="downloaded" if completed_here else "skipped",
                            local_path=str(existing_local),
                            quality=local_quality,
                            bytes_downloaded=existing_size,
                            bytes_total=existing_size,
                            upload_requested=int(will_upload),
                            error_message="" if completed_here else "本地已有符合画质的完整文件，跳过",
                        )
                        _emit_item_updated(it)
                        if will_upload:
                            await _enqueue_for_upload(
                                item_id=item_id,
                                viewkey=vkey,
                                uploader_folder=uploader_folder,
                                download_dir=existing_local.parent,
                                local_path=existing_local,
                                page_url=item["page_url"],
                                file_size=existing_size,
                                published_at=pub_date,
                                site=item_site,
                            )
                        await _refresh_job_progress()
                        return

                    required_bytes = 0
                    disk_wait_rounds = 0
                    max_disk_wait_rounds = 60
                    outcome = None

                    handoff_slot_to_upload = False
                    while True:
                        use_hls = video_format == "hls" if video_format else is_hls_url(item["download_url"]) or (
                            partial_path is not None and partial_path.name.endswith(".hls")
                        )
                        ok_slot, slot_err = await scheduler.acquire_download_slot(
                            will_upload=will_upload,
                            is_hls=use_hls,
                            required_bytes=required_bytes,
                            cancel_event=ctx.cancel_event,
                            on_wait=lambda msg: self.events.emit_log("INFO", msg, job_id=job_id),
                            on_request_flush=upload_pool.request_flush_nowait if auto_upload else None,
                        )
                        if not ok_slot:
                            if ctx.cancel_event.is_set():
                                return
                            it = await self.repo.update_job_item(
                                item_id,
                                status="failed",
                                error_message=slot_err or "磁盘空间不足",
                            )
                            _emit_item_updated(it)
                            if slot_err:
                                self.events.emit_log("ERROR", slot_err, job_id=job_id)
                            _record_failed_url(uploader_folder, item["page_url"])
                            await _refresh_job_progress()
                            return

                        download_active = True
                        current_item_status = "downloading"
                        pending_status_update: Optional[tuple[str, int, int]] = None
                        status_sync_task: Optional[asyncio.Task] = None
                        try:
                            if ctx.cancel_event.is_set():
                                return
                            it = await self.repo.update_job_item(
                                item_id,
                                status="downloading",
                                retry_count=pass_num - 1,
                                upload_requested=int(will_upload),
                                error_message="",
                            )
                            if ctx.cancel_event.is_set():
                                return
                            _emit_item_updated(it)

                            async def _drain_item_status_updates() -> None:
                                nonlocal pending_status_update
                                while download_active and not ctx.cancel_event.is_set():
                                    update = pending_status_update
                                    if update is None:
                                        return
                                    pending_status_update = None
                                    target_status, dl_b, tot_b = update
                                    fields: Dict[str, Any] = {"status": target_status}
                                    if dl_b > 0:
                                        fields["bytes_downloaded"] = dl_b
                                    if tot_b > 0:
                                        fields["bytes_total"] = tot_b
                                    updated = await self.repo.update_job_item(item_id, **fields)
                                    if download_active and not ctx.cancel_event.is_set():
                                        _emit_item_updated(updated)

                            def _on_progress(
                                dl_bytes: int,
                                tot_bytes: int,
                                speed_bps: float,
                                phase: str = "downloading",
                            ) -> None:
                                nonlocal current_item_status, pending_status_update, status_sync_task
                                if not download_active or ctx.cancel_event.is_set():
                                    return
                                norm_phase = (phase or "downloading").strip().lower()
                                self.events.emit_item_progress(
                                    job_id,
                                    item_id,
                                    dl_bytes,
                                    tot_bytes,
                                    speed_bps,
                                    phase=norm_phase,
                                    estimated_total=(use_hls and norm_phase == "downloading"),
                                )
                                if use_hls:
                                    target_status = "remuxing" if norm_phase == "remuxing" else "downloading"
                                    if target_status != current_item_status:
                                        current_item_status = target_status
                                        pending_status_update = (target_status, max(0, int(dl_bytes)), max(0, int(tot_bytes)))
                                        if status_sync_task is None or status_sync_task.done():
                                            status_sync_task = asyncio.create_task(_drain_item_status_updates())
                                scheduler.emit_status()

                            if use_hls:
                                outcome = await download_hls_to_mp4(
                                    session=dl_session,
                                    parse_ctx=site_ctx,
                                    selectors=settings.selectors,
                                    viewkey=vkey,
                                    title=item["title"],
                                    playlist_url=item["download_url"],
                                    page_url=item["page_url"],
                                    referer_url=item["referer_url"],
                                    quality=item["quality"],
                                    download_dir=dl_dir,
                                    temp_dir=tmp_dir,
                                    partial_path=partial_path,
                                    replace_existing=redownload,
                                    disk_budget=disk_budget,
                                    cookie_str=site_cookie,
                                    proxy_url=settings.normalized_proxy,
                                    preferred_qualities=requested,
                                    xh_preferred_codec=settings.xh_preferred_codec,
                                    max_attempts=settings.download_attempts,
                                    segment_concurrency=per_video_hls_workers,
                                    max_buffer_bytes=HLS_JOB_BUFFER_BYTES,
                                    segment_semaphore=hls_segment_semaphore,
                                    memory_budget=hls_memory_budget,
                                    spill_to_disk=True,
                                    retry_delay_base=settings.retry_delay_base,
                                    retry_delay_max=settings.retry_delay_max,
                                    request_timeout=settings.request_timeout,
                                    min_file_size_bytes=settings.min_file_size_bytes,
                                    cancel_event=ctx.cancel_event,
                                    on_progress=_on_progress,
                                    on_log=lambda lvl, msg: self.events.emit_log(lvl, msg, job_id=job_id),
                                )
                            else:
                                outcome = await download_mp4_with_resume(
                                    session=dl_session,
                                    parse_ctx=site_ctx,
                                    selectors=settings.selectors,
                                    viewkey=vkey,
                                    title=item["title"],
                                    download_url=item["download_url"],
                                    page_url=item["page_url"],
                                    referer_url=item["referer_url"],
                                    quality=item["quality"],
                                    download_dir=dl_dir,
                                    temp_dir=tmp_dir,
                                    partial_path=partial_path,
                                    replace_existing=redownload,
                                    disk_budget=disk_budget,
                                    cookie_str=site_cookie,
                                    proxy_url=settings.normalized_proxy,
                                    preferred_qualities=requested,
                                    xh_preferred_codec=settings.xh_preferred_codec,
                                    max_attempts=settings.download_attempts,
                                    range_connections=4,
                                    range_semaphore=mp4_range_semaphore,
                                    retry_delay_base=settings.retry_delay_base,
                                    retry_delay_max=settings.retry_delay_max,
                                    request_timeout=settings.request_timeout,
                                    min_file_size_bytes=settings.min_file_size_bytes,
                                    cancel_event=ctx.cancel_event,
                                    on_progress=_on_progress,
                                    on_log=lambda lvl, msg: self.events.emit_log(lvl, msg, job_id=job_id),
                                )
                        finally:
                            download_active = False
                            pending_status_update = None
                            if status_sync_task is not None:
                                with contextlib.suppress(Exception):
                                    await asyncio.shield(status_sync_task)
                            self.events.clear_item_progress(item_id)
                            if outcome is not None and outcome.success and outcome.local_path is not None and will_upload:
                                handoff_slot_to_upload = True
                            else:
                                await scheduler.release_download_slot()

                        if (
                            outcome is not None
                            and not outcome.success
                            and not outcome.cancelled
                            and (getattr(outcome, "disk_wait", False) or getattr(outcome, "disk_wait_bytes", 0) > 0)
                            and will_upload
                            and not ctx.cancel_event.is_set()
                            and disk_wait_rounds < max_disk_wait_rounds
                        ):
                            disk_wait_rounds += 1
                            required_bytes = int(outcome.disk_wait_bytes)
                            scheduler.record_video_size(required_bytes)
                            it = await self.repo.update_job_item(
                                item_id,
                                status="pending",
                                temp_path=str(outcome.temp_path or ""),
                                bytes_downloaded=outcome.file_size,
                                quality=outcome.quality or item["quality"],
                                download_url=outcome.download_url or item["download_url"],
                                error_message="",
                            )
                            _emit_item_updated(it)
                            if auto_upload:
                                await upload_pool.request_flush()
                            refreshed_item = await self.repo.get_job_item(item_id)
                            if refreshed_item:
                                item = refreshed_item
                                if item.get("temp_path"):
                                    partial_path = Path(item["temp_path"])
                            continue
                        break

                    if outcome is None:
                        return

                    if outcome.cancelled or (ctx.cancel_event.is_set() and not outcome.success):
                        reason = "因触发网盘限额已暂停" if self._current_halt_reason else "已取消"
                        if outcome.temp_path:
                            reason += "（断点已保留）"
                        it = await self.repo.update_job_item(
                            item_id,
                            status="cancelled",
                            temp_path=str(outcome.temp_path or ""),
                            bytes_downloaded=outcome.file_size,
                            quality=outcome.quality or item["quality"],
                            download_url=outcome.download_url or item["download_url"],
                            error_message=reason,
                        )
                        _emit_item_updated(it)
                        return

                    if not outcome.success or outcome.local_path is None:
                        it = await self.repo.update_job_item(
                            item_id,
                            status="failed",
                            temp_path=str(outcome.temp_path or ""),
                            bytes_downloaded=outcome.file_size,
                            quality=outcome.quality or item["quality"],
                            download_url=outcome.download_url or item["download_url"],
                            error_message=outcome.error or "下载失败",
                        )
                        _emit_item_updated(it)
                        if (
                            pass_num == 1 and allow_reparse_retry and item.get("page_url")
                            and getattr(outcome, "retryable", True)
                            and not (outcome.error or "").startswith(("磁盘", "写入", "单文件"))
                        ):
                            pass_failed.append(item_id)
                        else:
                            _record_failed_url(uploader_folder, item["page_url"])
                        self.events.emit_log("WARNING", f"下载失败: {item['title']} ({outcome.error})", job_id=job_id)
                        await _refresh_job_progress()
                        return

                    try:
                        scheduler.record_video_size(outcome.file_size)
                        pub_date = str(item.get("published_at") or "").strip()
                        dur_sec = int(item.get("duration_seconds") or 0)
                        if not pub_date or dur_sec <= 0:
                            existing_video = ledger or (await self.repo.get_video(vkey) if vkey else None)
                            if existing_video:
                                pub_date = pub_date or str(existing_video.get("published_at") or "").strip()
                                if dur_sec <= 0:
                                    dur_sec = int(existing_video.get("duration_seconds") or 0)
                        await self.repo.upsert_video(
                            vkey,
                            site=item_site,
                            title=item["title"],
                            uploader=item["uploader"],
                            uploader_display_name=_resolve_item_display_name(item_id, item["uploader"]),
                            target_type=item["target_type"],
                            quality=outcome.quality or item["quality"],
                            video_page_url=item["page_url"],
                            status="downloaded",
                            local_path=str(outcome.local_path),
                            file_size=outcome.file_size,
                            downloaded_at=utc_now_iso(),
                            force_status=True,
                            upload_requested=will_upload,
                            published_at=pub_date,
                            duration_seconds=dur_sec,
                        )
                        it = await self.repo.update_job_item(
                            item_id,
                            status="downloaded",
                            quality=outcome.quality or item["quality"],
                            download_url=outcome.download_url or item["download_url"],
                            local_path=str(outcome.local_path),
                            temp_path="",
                            bytes_downloaded=outcome.file_size,
                            bytes_total=outcome.file_size,
                            error_message="",
                        )
                        _emit_item_updated(it)

                        self.events.emit_log(
                            "INFO",
                            f"下载成功: {item['title']} ({outcome.quality or item['quality']}, "
                            f"{outcome.file_size / (1024 * 1024):.1f} MB)",
                            job_id=job_id,
                        )

                        if will_upload:
                            await _enqueue_for_upload(
                                item_id=item_id,
                                viewkey=vkey,
                                uploader_folder=uploader_folder,
                                download_dir=dl_dir,
                                local_path=outcome.local_path,
                                page_url=item["page_url"],
                                file_size=outcome.file_size,
                                published_at=pub_date,
                                site=item_site,
                            )
                    finally:
                        if handoff_slot_to_upload:
                            handoff_slot_to_upload = False
                            await scheduler.release_download_slot()

                    await _refresh_job_progress()

                worker_count = min(len(active_target_ids), max(1, settings.max_concurrent_downloads))
                if worker_count > 0:
                    ready_queue: asyncio.Queue[Optional[int]] = asyncio.Queue()
                    in_window_ids: Set[int] = set()
                    window_sem: Optional[asyncio.Semaphore] = None
                    producer_task: Optional[asyncio.Task] = None

                    if active_parse_specs:
                        prefetch_window = max(8, max(1, settings.max_concurrent_downloads) * 3)
                        parse_concurrency = max(1, min(settings.max_concurrent_video_details, 6))
                        window_sem = asyncio.Semaphore(prefetch_window)

                        async def _preparse_producer() -> None:
                            parse_input: asyncio.Queue[Optional[int]] = asyncio.Queue()
                            for iid in active_target_ids:
                                parse_input.put_nowait(iid)
                            for _ in range(parse_concurrency):
                                parse_input.put_nowait(None)

                            async def _parse_worker() -> None:
                                assert window_sem is not None
                                while True:
                                    iid = await parse_input.get()
                                    try:
                                        if iid is None:
                                            return
                                        if ctx.cancel_event.is_set():
                                            continue
                                        spec = active_parse_specs.get(iid)
                                        if spec is None:
                                            ready_queue.put_nowait(iid)
                                            continue

                                        if not redownload and not require_detail_for_skipped:
                                            spec_vk = extract_viewkey_from_url(spec.page_url) or ""
                                            if spec_vk:
                                                live_ledger = await self.repo.get_video(spec_vk)
                                                if (
                                                    live_ledger and normalize_site(live_ledger.get("site")) == spec.site
                                                    and _uploaded_ledger_satisfies_request(
                                                        live_ledger, _resolve_item_qualities(iid), page_url=spec.page_url,
                                                    )
                                                ):
                                                    row_live = await self.repo.get_job_item(iid)
                                                    temp_val = str((row_live or {}).get("temp_path") or "")
                                                    cleaned = False
                                                    if temp_val:
                                                        p_live = Path(temp_val)
                                                        if not p_live.is_symlink() and is_within_directory(p_live, self.env.temp_dir):
                                                            cleaned = await asyncio.to_thread(_cleanup_stale_temp_path, p_live)
                                                    it = await self.repo.update_job_item(
                                                        iid,
                                                        status="skipped",
                                                        temp_path="" if cleaned else temp_val,
                                                        error_message=(
                                                            "已在云端上传记录中，跳过（已清理残留临时文件）"
                                                            if cleaned
                                                            else "已在云端上传记录中，跳过"
                                                        ),
                                                    )
                                                    _emit_item_updated(it)
                                                    if cleaned:
                                                        self.events.broadcast("overview_changed", {})
                                                    await _refresh_job_progress()
                                                    continue

                                        try:
                                            await until_stopped(window_sem.acquire(), ctx.cancel_event)
                                        except StopRequested:
                                            continue

                                        handed_off = False
                                        try:
                                            if ctx.cancel_event.is_set():
                                                continue

                                            details = await fetch_video_details_batch(
                                                self._ctx_for_site(ctx, spec.site),
                                                [(spec.page_url, spec.page_num, spec.item_num)],
                                                settings.selectors,
                                                concurrency=1,
                                                preferred_qualities=_resolve_item_qualities(iid),
                                                include_keywords=include_keywords,
                                                exclude_keywords=exclude_keywords,
                                                uploader_hint=spec.uploader_hint,
                                                xh_preferred_codec=settings.xh_preferred_codec,
                                                timeout=settings.request_timeout,
                                            )
                                            detail = details[0] if details else VideoDetail(
                                                viewkey=extract_viewkey_from_url(spec.page_url) or "",
                                                title="",
                                                page_url=spec.page_url,
                                                referer_url=spec.page_url,
                                                error="未解析到视频详情",
                                            )

                                            if ctx.cancel_event.is_set():
                                                continue
                                            if detail.error == "操作已取消":
                                                it = await self.repo.update_job_item(iid, status="cancelled", error_message="已取消")
                                                _emit_item_updated(it)
                                                continue

                                            if pass_num == 1 and on_detail_parsed is not None and (not detail.error or detail.filtered_out):
                                                try:
                                                    await on_detail_parsed(detail)
                                                except Exception as link_err:
                                                    self.events.emit_log(
                                                        "WARNING",
                                                        f"博主联动处理失败: {link_err}",
                                                        job_id=job_id,
                                                    )

                                            if ctx.cancel_event.is_set():
                                                continue

                                            if detail.filtered_out:
                                                it = await self.repo.update_job_item(
                                                    iid,
                                                    status="skipped",
                                                    error_message=detail.error or "不符合画质或关键词筛选，跳过",
                                                )
                                                _emit_item_updated(it)
                                                await _refresh_job_progress()
                                                continue

                                            err_msg = detail.error or (
                                                "未解析到视频标识或 MP4 直链"
                                                if not detail.download_url or not detail.viewkey
                                                else ""
                                            )
                                            if err_msg:
                                                it = await self.repo.update_job_item(
                                                    iid,
                                                    status="failed",
                                                    error_message=err_msg,
                                                )
                                                _emit_item_updated(it)
                                                self.events.emit_log(
                                                    "WARNING",
                                                    f"视频解析失败 [{detail.viewkey or spec.page_url}]: {err_msg}",
                                                    job_id=job_id,
                                                )
                                                folder = _target_folder_name(
                                                    spec.default_uploader, spec.default_type, site=spec.site, page_url=spec.page_url
                                                )
                                                _record_failed_url(folder, spec.page_url)
                                                await _refresh_job_progress()
                                                continue

                                            resolved_uploader = (
                                                (detail.uploader_username or spec.default_uploader)
                                                if spec.group_by_uploader
                                                else spec.default_uploader
                                            )
                                            resolved_type = (
                                                (detail.uploader_type or spec.default_type)
                                                if spec.group_by_uploader
                                                else spec.default_type
                                            )
                                            detail_dn = (detail.uploader_display_name or "").strip()
                                            if detail_dn:
                                                item_display_names[iid] = detail_dn
                                                for alias in (resolved_uploader, detail.uploader_username):
                                                    alias_key = str(alias or "").strip().lower()
                                                    if alias_key and alias_key not in known_display_names:
                                                        known_display_names[alias_key] = detail_dn
                                            patch: Dict[str, Any] = {
                                                "viewkey": detail.viewkey,
                                                "uploader": resolved_uploader,
                                                "target_type": resolved_type,
                                                "download_url": detail.download_url,
                                                "video_format": detail.video_format,
                                                "referer_url": detail.referer_url,
                                                "quality": detail.quality,
                                            }
                                            if pass_num == 2:
                                                # A fresh signed URL must not change the original item's identity or folder.
                                                for key in ("viewkey", "uploader", "target_type"):
                                                    patch.pop(key)
                                            elif detail.title:
                                                patch["title"] = detail.title
                                            if detail.published_at:
                                                patch["published_at"] = detail.published_at
                                            if detail.duration_seconds > 0:
                                                patch["duration_seconds"] = detail.duration_seconds
                                            it = await self.repo.update_job_item(iid, **patch)
                                            if ctx.cancel_event.is_set():
                                                continue
                                            _emit_item_updated(it)

                                            in_window_ids.add(iid)
                                            ready_queue.put_nowait(iid)
                                            handed_off = True
                                        finally:
                                            if not handed_off:
                                                window_sem.release()
                                    finally:
                                        parse_input.task_done()

                            pworkers = [asyncio.create_task(_parse_worker()) for _ in range(parse_concurrency)]
                            try:
                                await asyncio.gather(*pworkers)
                                if not ctx.cancel_event.is_set():
                                    await self._release_idle_http_sessions(ctx)
                            finally:
                                for pw in pworkers:
                                    if not pw.done():
                                        pw.cancel()
                                await asyncio.gather(*pworkers, return_exceptions=True)
                                for _ in range(worker_count):
                                    ready_queue.put_nowait(None)

                        producer_task = asyncio.create_task(_preparse_producer(), name=f"phdl-preparse-{job_id}")
                    else:
                        for iid in active_target_ids:
                            ready_queue.put_nowait(iid)
                        for _ in range(worker_count):
                            ready_queue.put_nowait(None)

                    async def _worker() -> None:
                        while True:
                            iid = await ready_queue.get()
                            try:
                                if iid is None or ctx.cancel_event.is_set():
                                    return
                                if window_sem is not None and iid in in_window_ids:
                                    in_window_ids.discard(iid)
                                    window_sem.release()
                                await _dl_one(iid)
                            finally:
                                ready_queue.task_done()

                    workers = [asyncio.create_task(_worker()) for _ in range(worker_count)]
                    try:
                        if producer_task is not None:
                            await asyncio.gather(producer_task, *workers)
                        else:
                            await asyncio.gather(*workers)
                    except BaseException:
                        if producer_task is not None and not producer_task.done():
                            producer_task.cancel()
                        for worker in workers:
                            worker.cancel()
                        tasks_to_wait = [*workers, *([producer_task] if producer_task is not None else [])]
                        await asyncio.gather(*tasks_to_wait, return_exceptions=True)
                        raise
                await _refresh_job_progress(force=True)

            return pass_failed

        cancel_watcher = asyncio.create_task(_wake_cancelled_pipeline(), name=f"phdl-cancel-pipeline-{job_id}")
        try:
            failed_item_ids_pass1 = await _download_items_pass(item_ids, pass_num=1, pass_parse_specs=parse_specs)

            if failed_item_ids_pass1 and not ctx.cancel_event.is_set():
                self.events.emit_log(
                    "INFO",
                    f"首轮有 {len(failed_item_ids_pass1)} 个下载失败，自动重新解析直链并重试...",
                    job_id=job_id,
                )
                failed_rows = await self.repo.get_job_items_by_ids(failed_item_ids_pass1)
                retry_specs = {
                    fid: _PendingParseSpec(
                        item_id=fid, page_url=row["page_url"], page_num=0, item_num=index,
                        default_uploader=row["uploader"], default_type=row["target_type"], site=_item_site(row),
                    )
                    for index, fid in enumerate(failed_item_ids_pass1, 1)
                    if (row := failed_rows.get(fid)) and row.get("page_url")
                }
                del failed_rows
                if retry_specs:
                    await _download_items_pass(list(retry_specs), pass_num=2, pass_parse_specs=retry_specs)
        except BaseException:
            ctx.cancel_event.set()
            raise
        finally:
            upload_results = []
            try:
                if upload_tasks:
                    await upload_pool.mark_downloads_done()
                    if not ctx.cancel_event.is_set():
                        with contextlib.suppress(Exception):
                            await self._release_idle_http_sessions(ctx)
                    try:
                        upload_results = await asyncio.gather(*upload_tasks, return_exceptions=True)
                    except asyncio.CancelledError:
                        ctx.cancel_event.set()
                        raise
                    finally:
                        await upload_session_cache.drain_initializers()
                    leftovers = await upload_pool.drain_all()
                    if leftovers:
                        try:
                            await _mark_entries_cancelled(leftovers)
                        finally:
                            await scheduler.on_upload_discarded(len(leftovers), sum(entry.file_size for entry in leftovers))
                    await _refresh_job_progress(force=True)
            finally:
                if not ctx.cancel_event.is_set():
                    cancel_watcher.cancel()
                await asyncio.gather(cancel_watcher, return_exceptions=True)
                self.events.clear_scheduler_status(job_id)

        for result in upload_results:
            if isinstance(result, Exception):
                raise result

        return dict(uploaded_by_uploader), dict(failed_urls_by_uploader)

    # ------------------------------------------------------------------
    # Job Executors
    # ------------------------------------------------------------------
    async def _add_job_items_batch(self, job_id: int, specs: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
        rows = await self.repo.add_job_items_batch(job_id, specs)
        if rows:
            self.events.broadcast("job_items_changed", {"job_id": job_id})
        return rows

    async def _create_items_from_details(
        self,
        job_id: int,
        details: List[VideoDetail],
        *,
        default_uploader: str = "Ungrouped",
        default_type: str = "model",
        group_by_uploader: bool = True,
        upload_requested: bool = False,
        site: str = "pornhub",
        seen_item_keys: Optional[Set[str]] = None,
    ) -> List[int]:
        norm_site = normalize_site(site)
        item_ids: List[int] = []
        selected: Dict[str, VideoDetail] = {}
        for detail in details:
            if detail.filtered_out or detail.error == "操作已取消":
                continue
            key = _item_key(detail.viewkey, detail.page_url)
            if seen_item_keys is not None and key in seen_item_keys:
                continue
            old = selected.get(key)
            if old is None or (old.error and not detail.error and detail.download_url):
                selected[key] = detail

        specs: List[Dict[str, Any]] = []
        for detail in selected.values():
            uploader = (detail.uploader_username or default_uploader) if group_by_uploader else default_uploader
            utype = (detail.uploader_type or default_type) if group_by_uploader else default_type
            item_site = "xhamster" if (norm_site == "xhamster" or is_xhamster_url(detail.page_url)) else "pornhub"
            error = detail.error or (
                "未解析到视频标识或媒体直链" if not detail.download_url or not detail.viewkey else ""
            )
            specs.append(
                {
                    "site": item_site,
                    "viewkey": detail.viewkey,
                    "title": detail.title,
                    "uploader": uploader,
                    "target_type": utype,
                    "page_url": detail.page_url,
                    "download_url": detail.download_url or "",
                    "video_format": detail.video_format,
                    "referer_url": detail.referer_url,
                    "quality": detail.quality,
                    "status": "failed" if error else "pending",
                    "error_message": error,
                    "upload_requested": upload_requested,
                    "published_at": detail.published_at,
                    "duration_seconds": detail.duration_seconds,
                }
            )
            if error:
                self.events.emit_log("WARNING", f"视频解析失败 [{detail.viewkey}]: {error}", job_id=job_id)

        rows = await self._add_job_items_batch(job_id, specs)
        if seen_item_keys is not None:
            seen_item_keys.update(selected)
        for row in rows:
            if row.get("status") == "pending":
                item_ids.append(int(row["id"]))

        updated_job = await self.repo.recalculate_job_counts(job_id)
        if updated_job:
            self.events.broadcast("job_updated", updated_job)
        return item_ids

    def _export_urls(self, details: List[VideoDetail]) -> List[str]:
        urls: List[str] = []
        seen_viewkeys: Set[str] = set()
        for detail in details:
            # Parsing checks title keywords and the requested MP4 qualities.
            # Rejected or incomplete details must not become exported links.
            if detail.error or not detail.download_url or not detail.viewkey or detail.viewkey in seen_viewkeys:
                continue
            seen_viewkeys.add(detail.viewkey)
            site = detect_site_from_url(detail.page_url or detail.referer_url)
            if site == "xhamster" and is_xhamster_short_url(detail.page_url):
                urls.append(safe_video_page_url(detail.page_url, site, detail.viewkey))
            else:
                urls.append(build_video_page_url(site, detail.viewkey))
        return urls

    @staticmethod
    def _detail_failures(details: List[VideoDetail]) -> Set[str]:
        valid = {detail.viewkey or detail.page_url for detail in details if detail.download_url and not detail.error}
        return {
            detail.viewkey or detail.page_url for detail in details
            if not detail.filtered_out and detail.error != "操作已取消"
            and (detail.error or not detail.download_url or not detail.viewkey)
        } - valid

    async def _record_export_result(self, job_id: int, details: List[VideoDetail]) -> None:
        urls = self._export_urls(details)
        failures = self._detail_failures(details)
        error_patch = {}
        if failures:
            first = next(
                d for d in details
                if (d.viewkey or d.page_url) in failures and not d.filtered_out and d.error != "操作已取消"
            )
            job = await self.repo.get_job(job_id)
            errors = [(job or {}).get("error_message"), f"{len(failures)} 条解析失败：{first.error or '缺少视频或媒体信息'}"]
            error_patch["error_message"] = "；".join(error for error in errors if error)
        await self.repo.update_job(
            job_id, export_text=("\n".join(urls) + "\n") if urls else "",
            total_items=len(urls) + len(failures), done_items=len(urls), failed_items=len(failures),
            **error_patch,
        )
        self.events.emit_log("INFO", f"已导出 {len(urls)} 条链接，{len(failures)} 条解析失败。", job_id=job_id)

    async def _scan_target_with_details(
        self,
        job_id: int,
        *,
        ctx: TaskHttpContext,
        list_url: str,
        target_type: str,
        settings: RuntimeSettings,
        site: str = "pornhub",
        pages_spec: Optional[str] = None,
        videos_spec: Optional[str] = None,
        catch_up: bool = False,
        skip_vkeys: Optional[Set[str]] = None,
        lookup_skipped: Optional[Callable[[List[str]], Awaitable[Set[str]]]] = None,
        preferred_qualities: Optional[Set[str]] = None,
        include_keywords: Optional[Set[str]] = None,
        exclude_keywords: Optional[Set[str]] = None,
        uploader_hint: Optional[Tuple[str, str]] = None,
        on_profile: Optional[Callable[[str, str], Awaitable[None]]] = None,
        on_canonical_target: Optional[Callable[[str, str], Awaitable[None]]] = None,
        on_subscribe_action: Optional[Callable[[SubscribeAction, str], Awaitable[None]]] = None,
        on_page_progress: Optional[Callable[[int, int, int], None]] = None,
        on_scan_error: Optional[Callable[[str], None]] = None,
        xh_first_pages: Optional[XhFirstPages] = None,
    ) -> Tuple[List[ListedVideo], List[VideoDetail]]:
        """Scan list pages with 4-way prefetch and stream details through one concurrency limit."""
        site_ctx = self._ctx_for_site(ctx, site)
        detail_semaphore = asyncio.Semaphore(max(1, settings.max_concurrent_video_details))
        page_detail_tasks: deque[asyncio.Task] = deque()
        details: List[VideoDetail] = []
        active_hint: Optional[Tuple[str, str]] = uploader_hint

        async def _handle_canonical(canon_type: str, canon_user: str) -> None:
            nonlocal active_hint
            if active_hint is not None and active_hint[0] not in {"My_Liked", "My_Favorites"}:
                active_hint = (canon_user, canon_type)
            if on_canonical_target is not None:
                await on_canonical_target(canon_type, canon_user)

        async def _parse_page_details(page_items: List[ListedVideo]) -> List[VideoDetail]:
            return await fetch_video_details_batch(
                site_ctx,
                [(lv.url, lv.page_num, lv.item_num) for lv in page_items],
                settings.selectors,
                concurrency=settings.max_concurrent_video_details,
                preferred_qualities=preferred_qualities,
                include_keywords=include_keywords,
                exclude_keywords=exclude_keywords,
                uploader_hint=active_hint,
                semaphore=detail_semaphore,
                xh_preferred_codec=settings.xh_preferred_codec,
                timeout=settings.request_timeout,
            )

        async def _on_page(page_items: List[ListedVideo]) -> None:
            page_detail_tasks.append(asyncio.create_task(_parse_page_details(page_items)))
            if len(page_detail_tasks) >= max(2, 2 * settings.max_concurrent_list_pages):
                details.extend(await page_detail_tasks.popleft())

        self.events.emit_log(
            "INFO",
            f"列表预取并发 {settings.max_concurrent_list_pages}，详情并发 "
            f"{settings.max_concurrent_video_details}，已启用边扫描边解析。",
            job_id=job_id,
        )
        try:
            scan_kwargs: Dict[str, Any] = {
                "target_type": target_type,
                "pages_spec": pages_spec,
                "videos_spec": videos_spec,
                "catch_up": catch_up,
                "skip_vkeys": skip_vkeys,
                "delay_min": settings.page_delay_min,
                "delay_max": settings.page_delay_max,
                "page_concurrency": settings.max_concurrent_list_pages,
                "timeout": settings.request_timeout,
                "profile_username": uploader_hint[0] if uploader_hint else None,
                "on_profile": on_profile,
                "on_page": _on_page,
                "on_error": on_scan_error,
            }
            if xh_first_pages is not None:
                scan_kwargs["xh_first_pages"] = xh_first_pages
            if lookup_skipped is not None:
                scan_kwargs["lookup_skipped"] = lookup_skipped
            if on_canonical_target is not None:
                scan_kwargs["on_canonical_target"] = _handle_canonical
            if on_subscribe_action is not None:
                scan_kwargs["on_subscribe_action"] = on_subscribe_action
            if on_page_progress is not None:
                scan_kwargs["on_page_progress"] = on_page_progress
            listed = await scan_list_pages(
                site_ctx,
                list_url,
                settings.selectors,
                **scan_kwargs,
            )
        except BaseException:
            for task in page_detail_tasks:
                task.cancel()
            await asyncio.gather(*page_detail_tasks, return_exceptions=True)
            raise

        if not listed:
            return [], []

        self.events.emit_log(
            "INFO",
            f"列表扫描完成：共 {len(listed)} 个视频，等待 "
            f"{len(page_detail_tasks)} 个详情批次完成...",
            job_id=job_id,
        )
        if page_detail_tasks:
            try:
                detail_groups = await asyncio.gather(*page_detail_tasks)
            except BaseException:
                for task in page_detail_tasks:
                    task.cancel()
                await asyncio.gather(*page_detail_tasks, return_exceptions=True)
                raise
            details.extend(detail for group in detail_groups for detail in group)
        elif not details:
            # Compatibility path for scanners that do not stream page callbacks.
            details = await _parse_page_details(listed)
        details.sort(key=lambda d: (d.page_num, d.item_num))
        return listed, details

    async def _maybe_track_creator(
        self,
        job_id: int,
        username: str,
        target_type: str,
        *,
        display_name: str = "",
        avatar_url: str = "",
        tracked_keys: Set[Tuple[str, str]],
        site: str = "pornhub",
    ) -> None:
        norm_site = normalize_site(site)
        uname = (username or "").strip()
        utype = (target_type or ("creator" if norm_site == "xhamster" else "model")).strip().lower()
        if not uname or uname == "_currentUser_":
            return
        allowed_types = {"creator", "pornstar", "users", "channel"} if norm_site == "xhamster" else {"model", "pornstar"}
        if utype not in allowed_types:
            dedup = (f"{norm_site}:{utype}", uname.lower())
            if dedup not in tracked_keys and utype == "channel":
                tracked_keys.add(dedup)
                self.events.emit_log("INFO", f"跳过加入自动追更 '{uname}'：暂不支持 Channel 类型追更。", job_id=job_id)
            return
        dedup = (f"{norm_site}:{utype}", uname.lower())
        if dedup in tracked_keys:
            return
        tracked_keys.add(dedup)
        target, created = await self.repo.ensure_target(
            uname,
            utype,
            avatar_url=avatar_url,
            display_name=display_name,
            site=norm_site,
        )
        shown = (target or {}).get("display_name") or display_name or uname
        if created:
            self.events.emit_log("INFO", f"已自动加入追更目标: {shown} ({utype})", job_id=job_id)
            self.events.broadcast("targets_changed", {})
            self.events.broadcast("overview_changed", {})
        else:
            if avatar_url.strip() or display_name.strip():
                self.events.broadcast("targets_changed", {})
            self.events.emit_log("INFO", f"已在自动追更列表中: {shown} ({utype})", job_id=job_id)

    async def _maybe_subscribe_creator(
        self,
        job_id: int,
        ctx: TaskHttpContext,
        action: Optional[SubscribeAction],
        *,
        referer_url: str,
        creator_label: str,
        dedup_key: str,
        subscribed_keys: Set[str],
        timeout: float,
    ) -> Optional[SubscribeResult]:
        if ctx.cancel_event.is_set():
            return None
        site_prefix = (action.site if action and action.site else "").strip().lower()
        raw_key = (action.creator_id if action and action.creator_id else dedup_key).strip().lower()
        key = f"{site_prefix}:{raw_key}" if (site_prefix and raw_key and not raw_key.startswith(f"{site_prefix}:")) else raw_key
        if not key or key in subscribed_keys:
            return None
        subscribed_keys.add(key)

        res = await subscribe_from_action(
            ctx,
            action,
            referer_url=referer_url,
            label=creator_label,
            timeout=timeout,
        )
        if res.status == "already_subscribed":
            self.events.emit_log("INFO", f"已订阅博主 '{creator_label}'，跳过重复订阅。", job_id=job_id)
        elif res.ok:
            self.events.emit_log("INFO", f"已自动订阅博主: {creator_label}", job_id=job_id)
            self.events.broadcast("subscriptions_changed", {})
        else:
            self.events.emit_log("WARNING", f"自动订阅博主 '{creator_label}' 失败: {res.message}", job_id=job_id)
        return res

    async def _exec_manual_target(
        self,
        job_id: int,
        params: Dict[str, Any],
        settings: RuntimeSettings,
        ctx: TaskHttpContext,
    ) -> None:
        site = normalize_site(params.get("site"))
        site_ctx = self._ctx_for_site(ctx, site)
        usernames: List[str] = [str(u).strip() for u in (params.get("usernames") or []) if str(u).strip()]
        raw_type = (params.get("target_type") or "").strip().lower()
        if site == "xhamster" and raw_type == "user":
            raw_type = "users"
        quality_setting = params.get("quality")
        qualities = _quality_set(settings.preferred_quality if quality_setting is None else quality_setting)
        include_kw = _split_csv_set(params.get("keywords"), lower=True)
        exclude_kw = _split_csv_set(params.get("exclude_keywords"), lower=True)
        pages_spec = (params.get("pages") or "").strip() or None
        videos_spec = (params.get("videos") or "").strip() or None
        redownload = bool(params.get("redownload", False))
        export_only = bool(params.get("export_only", False))
        shorts_only = site == "xhamster" and raw_type != "favorites" and bool(params.get("shorts_only", False))
        auto_upload = _effective_auto_upload(params, settings)
        add_to_auto_track = bool(params.get("add_to_auto_track", False))
        subscribe_creator = bool(params.get("subscribe_creator", False))
        historical_items = (
            await self.repo.list_job_items(job_id) if not export_only and params.get("resume_mode") == "rescan" else []
        )
        existing_keys = {_item_key(item["viewkey"], item["page_url"]) for item in historical_items}

        targets: List[Tuple[str, str]] = []
        target_aliases: Dict[str, List[str]] = {}
        resolved_profile_names: Dict[str, str] = {}
        resolved_profile_avatars: Dict[str, str] = {}
        xh_first_pages = None
        if site == "xhamster" and raw_type in {"", "auto"} and not shorts_only:
            pages = parse_page_video_specs(videos_spec) if videos_spec else parse_page_specs(pages_spec)
            if pages is None or 1 in pages:
                xh_first_pages = XhFirstPages()
            del pages
        if raw_type == "liked":
            targets.append(("_currentUser_", "liked"))
        elif site == "xhamster" and raw_type == "favorites":
            targets.append(("_currentUser_", "favorites"))
        else:
            if not usernames and raw_type == "favorites" and site == "pornhub" and settings.ph_logged_in_username:
                usernames = [settings.ph_logged_in_username]
            seen_users: Set[str] = set()
            explicit_types = (
                {"creator", "pornstar", "users", "channel"}
                if site == "xhamster"
                else {"model", "pornstar", "favorites"}
            )
            for uname in usernames:
                if uname.casefold() in seen_users:
                    continue
                seen_users.add(uname.casefold())
                if raw_type in explicit_types:
                    resolved = raw_type
                    resolved_uname = uname
                elif site == "xhamster":
                    detected = await resolve_xhamster_target_with_profile(
                        site_ctx, uname, timeout=settings.request_timeout, first_pages=xh_first_pages,
                    )
                    if detected:
                        resolved, resolved_uname, det_name, det_avatar = detected
                        for key in dict.fromkeys((resolved_uname, uname)):
                            if det_name:
                                resolved_profile_names[key] = det_name
                            if det_avatar:
                                resolved_profile_avatars[key] = det_avatar
                    else:
                        resolved, resolved_uname = "creator", uname
                    if resolved_uname.casefold() != uname.casefold():
                        self.events.emit_log(
                            "INFO",
                            f"自动识别 xHamster 目标 '{uname}' 关联创作者主页 '{resolved_uname}' ({resolved})。",
                            job_id=job_id,
                        )
                    else:
                        self.events.emit_log("INFO", f"自动识别 xHamster 目标 '{resolved_uname}' 类型为 '{resolved}'。", job_id=job_id)
                else:
                    detected = await resolve_target_type(site_ctx, uname, timeout=settings.request_timeout)
                    if detected == "channel":
                        self.events.emit_log("WARNING", f"跳过 '{uname}'：识别为 Channel，当前不支持 Channel。", job_id=job_id)
                        continue
                    resolved = detected or "model"
                    resolved_uname = uname
                    self.events.emit_log("INFO", f"自动识别目标 '{uname}' 类型为 '{resolved}'。", job_id=job_id)
                aliases = target_aliases.setdefault(resolved_uname.casefold(), [])
                for cand_alias in (resolved_uname, uname):
                    if cand_alias and cand_alias not in aliases:
                        aliases.append(cand_alias)
                if not any(t_u.casefold() == resolved_uname.casefold() and t_t == resolved for t_u, t_t in targets):
                    targets.append((resolved_uname, resolved))

        if not targets:
            await self.repo.update_job(job_id, error_message="没有有效的下载目标")
            self.events.emit_log("WARNING", "没有有效的下载目标。", job_id=job_id)
            if not historical_items:
                return

        known_vkeys = set(params.get("skip_completed_viewkeys") or ())
        known_vkeys.update(existing_keys)

        async def lookup_uploaded(keys: List[str]) -> Set[str]:
            if not qualities:
                return await self.repo.get_known_viewkeys(keys, uploaded_only=True)
            rows = await self.repo.get_videos_by_viewkeys(keys)
            return {
                str(r["viewkey"])
                for r in rows
                if _uploaded_ledger_satisfies_request(r, qualities)
            }
        all_details: List[VideoDetail] = []
        scoped_listed: Dict[str, Tuple[ListedVideo, str, str]] = {}
        scan_errors: List[str] = []
        persisted_avatars: Dict[str, str] = dict(params.get("profile_avatars") or {})
        persisted_names: Dict[str, str] = dict(params.get("profile_names") or {})
        profile_avatars: Dict[str, str] = {**persisted_avatars, **resolved_profile_avatars}
        profile_names: Dict[str, str] = {**persisted_names, **resolved_profile_names}
        profile_lock = asyncio.Lock()
        backfilled_uploaders: Set[Tuple[str, str]] = set()

        async def _persist_manual_profile(
            keys: Iterable[str],
            target_type: str,
            url: str,
            display_name: str,
        ) -> None:
            clean_url = (url or "").strip()
            clean_name = (display_name or "").strip()
            if not clean_url and not clean_name:
                return
            unique_keys = [k for k in dict.fromkeys(str(x or "").strip() for x in keys) if k and k != "_currentUser_"]
            if not unique_keys:
                return
            async with profile_lock:
                for key in unique_keys:
                    await self.repo.update_target_profile_by_username(
                        key,
                        target_type,
                        avatar_url=clean_url,
                        display_name=clean_name,
                        site=site,
                    )
                    backfill_key = (site, key.lower() if key.isascii() else key)
                    if clean_name and backfill_key not in backfilled_uploaders:
                        await self.repo.update_videos_uploader_display_name(site, key, clean_name)
                        backfilled_uploaders.add(backfill_key)
                changed = False
                for key in unique_keys:
                    if clean_url and persisted_avatars.get(key) != clean_url:
                        profile_avatars[key] = clean_url
                        persisted_avatars[key] = clean_url
                        changed = True
                    if clean_name and persisted_names.get(key) != clean_name:
                        profile_names[key] = clean_name
                        persisted_names[key] = clean_name
                        changed = True
                if changed:
                    updated_job = await self.repo.merge_job_params(
                        job_id,
                        {"profile_avatars": dict(profile_avatars), "profile_names": dict(profile_names)},
                    )
                    if updated_job:
                        self.events.broadcast("job_updated", updated_job)

        if profile_avatars != persisted_avatars or profile_names != persisted_names:
            for t_uname, t_utype in targets:
                if t_uname == "_currentUser_":
                    continue
                t_keys = target_aliases.get(t_uname.casefold(), [t_uname])
                await _persist_manual_profile(
                    t_keys,
                    t_utype,
                    profile_avatars.get(t_uname) or "",
                    profile_names.get(t_uname) or "",
                )

        tracked_keys: Set[Tuple[str, str]] = set()
        subscribed_keys: Set[str] = set()

        for target_idx, (uname, utype) in enumerate(targets):
            if ctx.cancel_event.is_set():
                break
            list_url = build_target_list_url(
                uname if uname != "_currentUser_" else None,
                utype,
                site=site,
                shorts_only=shorts_only,
            )
            if utype == "liked":
                target_display = "Liked Videos"
            elif site == "xhamster" and utype == "favorites":
                target_display = "xHamster Favorites"
            else:
                target_display = profile_names.get(uname) or uname

            prior_found = len(scoped_listed)

            def _emit_manual_page_progress(
                page_num: int,
                _page_total: int,
                found_count: int,
                t_idx: int = target_idx,
                t_name: str = target_display,
                base_found: int = prior_found,
            ) -> None:
                self.events.emit_scan_status(
                    job_id,
                    {
                        "mode": "pages",
                        "target_index": t_idx + 1,
                        "total_targets": len(targets),
                        "current_target": t_name,
                        "page": int(page_num),
                        "found_videos": base_found + int(found_count),
                    },
                )

            _emit_manual_page_progress(1, 0, 0)

            active_uname = uname
            active_utype = utype
            if utype == "liked":
                resolved_user = "My_Liked"
            elif site == "xhamster" and utype == "favorites":
                resolved_user = "My_Favorites"
            else:
                resolved_user = uname

            async def _save_target_profile(
                url: str,
                display_name: str,
            ) -> None:
                target_user = active_uname
                target_type = active_utype
                if target_user == "_currentUser_":
                    await self.repo.update_target_profile_by_username(
                        target_user,
                        target_type,
                        avatar_url=url,
                        display_name=display_name,
                        site=site,
                    )
                    return
                keys = [target_user, uname, *target_aliases.get(uname.casefold(), ())]
                await _persist_manual_profile(keys, target_type, url, display_name)

            can_link_creator = (
                utype in ({"creator", "pornstar", "users", "channel"} if site == "xhamster" else {"model", "pornstar"})
                and uname != "_currentUser_"
            )
            subscribe_attempted = False

            async def _handle_list_subscribe(
                action: SubscribeAction,
                referer_url: str,
            ) -> None:
                nonlocal subscribe_attempted
                subscribe_attempted = True
                target_user = active_uname
                target_type = active_utype
                label = profile_names.get(target_user) or target_user
                sub_res = await self._maybe_subscribe_creator(
                    job_id,
                    site_ctx,
                    action,
                    referer_url=referer_url,
                    creator_label=label,
                    dedup_key=f"{target_type}:{target_user.lower()}",
                    subscribed_keys=subscribed_keys,
                    timeout=settings.request_timeout,
                )
                if sub_res and sub_res.avatar_url and not profile_avatars.get(target_user):
                    await _save_target_profile(sub_res.avatar_url, profile_names.get(target_user) or "")

            on_sub_cb = _handle_list_subscribe if (subscribe_creator and can_link_creator) else None
            page_errors: List[str] = []

            async def _handle_manual_canonical(canon_type: str, canon_user: str) -> None:
                nonlocal active_uname, active_utype, resolved_user
                if active_uname == "_currentUser_":
                    return
                prev_uname, prev_utype = active_uname, active_utype
                active_uname, active_utype = canon_user, canon_type
                resolved_user = canon_user
                if prev_uname in profile_avatars and canon_user not in profile_avatars:
                    profile_avatars[canon_user] = profile_avatars[prev_uname]
                if prev_uname in profile_names and canon_user not in profile_names:
                    profile_names[canon_user] = profile_names[prev_uname]
                aliases = target_aliases.setdefault(canon_user.casefold(), [])
                for cand_alias in (canon_user, prev_uname, *target_aliases.get(prev_uname.casefold(), ())):
                    if cand_alias and cand_alias not in aliases:
                        aliases.append(cand_alias)
                target_aliases[prev_uname.casefold()] = aliases
                self.events.emit_log(
                    "INFO",
                    f"目标 '{prev_uname}' ({prev_utype}) 重定向至新标识 '{canon_user}' ({canon_type})。",
                    job_id=job_id,
                )

            if export_only:
                listed, details = await self._scan_target_with_details(
                    job_id,
                    ctx=ctx,
                    list_url=list_url,
                    target_type=utype,
                    settings=settings,
                    site=site,
                    pages_spec=pages_spec,
                    videos_spec=videos_spec,
                    skip_vkeys=known_vkeys,
                    lookup_skipped=None if redownload or export_only or qualities else lookup_uploaded,
                    preferred_qualities=qualities,
                    include_keywords=include_kw,
                    exclude_keywords=exclude_kw,
                    uploader_hint=(resolved_user, utype),
                    on_profile=_save_target_profile,
                    on_canonical_target=_handle_manual_canonical if can_link_creator else None,
                    on_subscribe_action=on_sub_cb,
                    on_page_progress=_emit_manual_page_progress,
                    on_scan_error=page_errors.append,
                    xh_first_pages=xh_first_pages,
                )
                scan_errors.extend(f"{active_uname}: {error}" for error in page_errors)
            else:
                scan_kwargs: Dict[str, Any] = {
                    "target_type": utype,
                    "pages_spec": pages_spec,
                    "videos_spec": videos_spec,
                    "catch_up": False,
                    "skip_vkeys": known_vkeys,
                    "delay_min": settings.page_delay_min,
                    "delay_max": settings.page_delay_max,
                    "page_concurrency": settings.max_concurrent_list_pages,
                    "timeout": settings.request_timeout,
                    "profile_username": resolved_user,
                    "on_profile": _save_target_profile,
                    "on_page_progress": _emit_manual_page_progress,
                    "on_error": page_errors.append,
                }
                if xh_first_pages is not None:
                    scan_kwargs["xh_first_pages"] = xh_first_pages
                if not (redownload or export_only):
                    scan_kwargs["lookup_skipped"] = lookup_uploaded
                if can_link_creator:
                    scan_kwargs["on_canonical_target"] = _handle_manual_canonical
                if on_sub_cb is not None:
                    scan_kwargs["on_subscribe_action"] = on_sub_cb
                listed = await scan_list_pages(
                    site_ctx,
                    list_url,
                    settings.selectors,
                    **scan_kwargs,
                )
                details = []
                scan_errors.extend(f"{active_uname}: {error}" for error in page_errors)

            if subscribe_creator and can_link_creator and not subscribe_attempted and not ctx.cancel_event.is_set():
                # Fallback to profile homepage only if list pages yielded no subscribe button.
                if site == "xhamster":
                    profile_url = build_xhamster_profile_url(active_uname, active_utype)
                    profile_headers: Optional[Dict[str, str]] = {"Referer": "https://xhamster.com/"}
                else:
                    profile_url = f"{PH_ORIGIN}/{active_utype}/{urllib.parse.quote(active_uname, safe='')}"
                    profile_headers = None
                prof_res, _ = await site_ctx.fetch_with_pow(
                    profile_url,
                    headers=profile_headers,
                    timeout=max(5.0, float(settings.request_timeout)),
                    max_retries=1,
                    log_label=f"获取博主主页 {active_uname}",
                )
                if prof_res is not None and prof_res.status_code < 400:
                    fallback_action = (
                        extract_xhamster_subscribe_action_from_html(prof_res.text)
                        if site == "xhamster"
                        else extract_subscribe_action(prof_res.text)
                    )
                else:
                    fallback_action = None
                await _handle_list_subscribe(
                    fallback_action or SubscribeAction(site=site),
                    (prof_res.final_url if prof_res is not None else profile_url),
                )
                del prof_res

            if add_to_auto_track and can_link_creator and not ctx.cancel_event.is_set():
                await self._maybe_track_creator(
                    job_id,
                    active_uname,
                    active_utype,
                    display_name=profile_names.get(active_uname) or profile_names.get(uname) or "",
                    avatar_url=profile_avatars.get(active_uname) or profile_avatars.get(uname) or "",
                    tracked_keys=tracked_keys,
                    site=site,
                )

            if not listed:
                if not page_errors and not ctx.cancel_event.is_set():
                    self.events.emit_log("INFO", f"目标 '{active_uname}' ({active_utype}) 未发现待处理的视频。", job_id=job_id)
                continue

            if export_only:
                all_details.extend(details)
            else:
                for lv in listed:
                    key = _item_key(lv.viewkey, lv.url)
                    if key not in existing_keys and key not in scoped_listed:
                        scoped_listed[key] = (lv, resolved_user, active_utype)
            listed = []

        if xh_first_pages is not None:
            xh_first_pages.clear()
        if scan_errors:
            await self.repo.update_job(job_id, error_message=f"{len(scan_errors)} 页扫描未完成：{scan_errors[0]}")
        if export_only:
            await self._record_export_result(job_id, all_details)
            return

        if ctx.cancel_event.is_set() or (not scoped_listed and not historical_items):
            return

        all_item_ids, parse_specs, item_qualities = await self._prepare_resume_items(historical_items, params, settings)
        del historical_items, existing_keys
        listed_entries = list(scoped_listed.values())
        scoped_listed.clear()
        item_specs = [
            {
                "site": site,
                "viewkey": lv.viewkey,
                "title": lv.title or lv.viewkey or lv.url,
                "uploader": uname,
                "target_type": utype,
                "page_url": lv.url,
                "download_url": "",
                "referer_url": lv.url,
                "quality": "",
                "status": "pending",
                "error_message": "",
                "upload_requested": auto_upload,
                "published_at": lv.published_at,
                "duration_seconds": lv.duration_seconds,
            }
            for lv, uname, utype in listed_entries
        ]
        rows = await self._add_job_items_batch(job_id, item_specs)
        for row, (lv, uname, utype) in zip(rows, listed_entries):
            iid = int(row["id"])
            all_item_ids.append(iid)
            parse_specs[iid] = _PendingParseSpec(
                item_id=iid,
                page_url=lv.url,
                page_num=lv.page_num,
                item_num=lv.item_num,
                default_uploader=uname,
                default_type=utype,
                group_by_uploader=False,
                uploader_hint=(uname, utype),
                site=site,
            )
        del listed_entries, item_specs, rows
        known_vkeys.clear()
        updated_job = await self.repo.recalculate_job_counts(job_id)
        if updated_job:
            self.events.broadcast("job_updated", updated_job)
        self.events.emit_log(
            "INFO",
            f"列表扫描完成：共 {len(all_item_ids)} 个视频，启动流式按需解析、动态下载与实时上传...",
            job_id=job_id,
        )
        if all_item_ids and not ctx.cancel_event.is_set():
            self.events.clear_scan_status(job_id)
            await self._release_idle_http_sessions(ctx)
            await reclaim_memory(self.repo.db)

            async def _backfill_target_profile_from_detail(detail: VideoDetail) -> None:
                det_name = (detail.uploader_display_name or "").strip()
                det_avatar = (detail.uploader_avatar_url or "").strip()
                if not det_name and not det_avatar:
                    return
                det_user = (detail.uploader_username or "").strip()
                matched_keys: List[str] = []
                matched_type = (detail.uploader_type or ("creator" if site == "xhamster" else "model")).strip().lower()
                for t_uname, t_utype in targets:
                    if t_uname == "_currentUser_":
                        continue
                    aliases = target_aliases.get(t_uname.casefold(), [t_uname])
                    if not det_user or any(a.casefold() == det_user.casefold() for a in aliases) or len(targets) == 1:
                        matched_keys.extend(aliases)
                        matched_type = t_utype
                        break
                if det_user:
                    matched_keys.append(det_user)
                if matched_keys:
                    # Only fill missing fields from video detail pages so profile-page metadata stays authoritative.
                    existing_avatar = any(persisted_avatars.get(k) for k in matched_keys)
                    existing_name = any(persisted_names.get(k) for k in matched_keys)
                    await _persist_manual_profile(
                        matched_keys,
                        matched_type,
                        "" if existing_avatar else det_avatar,
                        "" if existing_name else det_name,
                    )

            await self._run_download_upload_pipeline(
                job_id,
                all_item_ids,
                settings,
                ctx,
                auto_upload=auto_upload,
                redownload=redownload,
                preferred_qualities=qualities,
                item_preferred_qualities=item_qualities or None,
                parse_specs=parse_specs,
                include_keywords=include_kw,
                exclude_keywords=exclude_kw,
                on_detail_parsed=_backfill_target_profile_from_detail,
                uploader_display_names=profile_names,
            )

    def _url_creator_linkage_handler(
        self, job_id: int, params: Dict[str, Any], settings: RuntimeSettings, ctx: TaskHttpContext,
    ) -> Optional[Callable[[VideoDetail], Awaitable[None]]]:
        add_to_auto_track = bool(params.get("add_to_auto_track", False))
        subscribe_creator = bool(params.get("subscribe_creator", False))
        if not (add_to_auto_track or subscribe_creator):
            return None

        creator_link_lock = asyncio.Lock()
        tracked_keys: Set[Tuple[str, str]] = set()
        subscribed_keys: Set[str] = set()

        async def _handle_url_creator_linkage(detail: VideoDetail) -> None:
            if ctx.cancel_event.is_set():
                return
            if not (detail.uploader_username or "").strip() and detail.subscribe_action is None:
                return
            async with creator_link_lock:
                detail_site = detect_site_from_url(detail.page_url)
                sub_res: Optional[SubscribeResult] = None
                uploader_name = (detail.uploader_username or "").strip()
                uploader_type = (
                    detail.uploader_type or ("creator" if detail_site == "xhamster" else "model")
                ).strip().lower()
                creator_label = (
                    (detail.uploader_display_name or "").strip()
                    or uploader_name
                    or (detail.subscribe_action.creator_id if detail.subscribe_action else "")
                    or detail.viewkey
                )
                if subscribe_creator:
                    dedup_key = (
                        f"{detail_site}:{uploader_type}:{uploader_name.lower()}"
                        if uploader_name
                        else f"{detail_site}:{detail.viewkey or detail.page_url}"
                    )
                    sub_res = await self._maybe_subscribe_creator(
                        job_id,
                        self._ctx_for_site(ctx, detail_site),
                        detail.subscribe_action or SubscribeAction(site=detail_site),
                        referer_url=detail.referer_url or detail.page_url,
                        creator_label=creator_label,
                        dedup_key=dedup_key,
                        subscribed_keys=subscribed_keys,
                        timeout=settings.request_timeout,
                    )
                if add_to_auto_track and uploader_name:
                    resolved_avatar = (
                        (sub_res.avatar_url if sub_res and sub_res.avatar_url else "")
                        or (detail.uploader_avatar_url or "").strip()
                    )
                    await self._maybe_track_creator(
                        job_id,
                        uploader_name,
                        uploader_type,
                        display_name=(detail.uploader_display_name or "").strip(),
                        avatar_url=resolved_avatar,
                        tracked_keys=tracked_keys,
                        site=detail_site,
                    )

        return _handle_url_creator_linkage

    async def _exec_manual_urls(
        self,
        job_id: int,
        params: Dict[str, Any],
        settings: RuntimeSettings,
        ctx: TaskHttpContext,
    ) -> None:
        video_urls, ignored = collect_video_urls(str(url) for url in (params.get("urls") or []))
        skipped_non_video = ignored + int(params.get("skipped_non_video") or 0)

        if skipped_non_video:
            self.events.emit_log("WARNING", f"已跳过 {skipped_non_video} 条非视频链接。", job_id=job_id)
        if not video_urls:
            await self.repo.update_job(job_id, error_message="未识别到有效的视频链接")
            self.events.emit_log("WARNING", "未识别到任何有效视频链接。", job_id=job_id)
            return

        quality_setting = params.get("quality")
        qualities = _quality_set(settings.preferred_quality if quality_setting is None else quality_setting)
        include_kw = _split_csv_set(params.get("keywords"), lower=True)
        exclude_kw = _split_csv_set(params.get("exclude_keywords"), lower=True)
        group_by_uploader = bool(params.get("group_by_uploader", True))
        redownload = bool(params.get("redownload", False))
        export_only = bool(params.get("export_only", False))
        auto_upload = _effective_auto_upload(params, settings)
        batch_folder = sanitize_filename(params.get("batch_name") or "url_batch")

        on_detail_parsed = self._url_creator_linkage_handler(job_id, params, settings, ctx)

        if export_only:
            self.events.emit_log("INFO", f"正在并发解析 {len(video_urls)} 条视频链接...", job_id=job_id)
            by_site_urls: Dict[str, List[Tuple[str, int, int]]] = defaultdict(list)
            for idx, u in enumerate(video_urls, start=1):
                by_site_urls[detect_site_from_url(u)].append((u, 1, idx))
            details: List[VideoDetail] = []
            for url_site, url_entries in by_site_urls.items():
                details.extend(
                    await fetch_video_details_batch(
                        self._ctx_for_site(ctx, url_site),
                        url_entries,
                        settings.selectors,
                        concurrency=settings.max_concurrent_video_details,
                        preferred_qualities=qualities,
                        include_keywords=include_kw,
                        exclude_keywords=exclude_kw,
                        xh_preferred_codec=settings.xh_preferred_codec,
                        timeout=settings.request_timeout,
                    )
                )
            details.sort(key=lambda d: (d.page_num, d.item_num))
            if on_detail_parsed is not None:
                for d in details:
                    if not d.error or d.filtered_out:
                        await on_detail_parsed(d)
            await self._record_export_result(job_id, details)
            return

        historical_items = await self.repo.list_job_items(job_id) if params.get("resume_mode") == "rescan" else []
        existing_keys = {_item_key(item["viewkey"], item["page_url"]) for item in historical_items}
        existing_keys.update(_item_key("", item["page_url"]) for item in historical_items)
        item_ids, parse_specs, item_qualities = await self._prepare_resume_items(historical_items, params, settings)
        del historical_items
        new_urls = [u for u in video_urls if _item_key("", u) not in existing_keys]
        item_specs = [
            {
                "site": detect_site_from_url(u),
                "viewkey": extract_viewkey_from_url(u) or "",
                "title": extract_viewkey_from_url(u) or u,
                "uploader": batch_folder,
                "target_type": "creator" if is_xhamster_url(u) else "model",
                "page_url": u,
                "download_url": "",
                "referer_url": u,
                "quality": "",
                "status": "pending",
                "error_message": "",
                "upload_requested": auto_upload,
            }
            for u in new_urls
        ]
        rows = await self._add_job_items_batch(job_id, item_specs)
        for idx, (row, u) in enumerate(zip(rows, new_urls), start=1):
            iid = int(row["id"])
            item_ids.append(iid)
            url_site = detect_site_from_url(u)
            parse_specs[iid] = _PendingParseSpec(
                item_id=iid,
                page_url=u,
                page_num=1,
                item_num=idx,
                default_uploader=batch_folder,
                default_type="creator" if url_site == "xhamster" else "model",
                group_by_uploader=group_by_uploader,
                site=url_site,
            )
        del item_specs, rows, existing_keys
        updated_job = await self.repo.recalculate_job_counts(job_id)
        if updated_job:
            self.events.broadcast("job_updated", updated_job)
        self.events.emit_log(
            "INFO",
            f"已入队 {len(item_ids)} 条链接，启动流式按需解析、动态下载与实时上传...",
            job_id=job_id,
        )
        url_profile_avatars: Dict[str, str] = dict(params.get("profile_avatars") or {})
        url_profile_names: Dict[str, str] = dict(params.get("profile_names") or {})
        url_profile_lock = asyncio.Lock()
        backfilled_uploaders: Set[Tuple[str, str]] = set()

        async def _handle_url_detail_parsed(detail: VideoDetail) -> None:
            if on_detail_parsed is not None:
                await on_detail_parsed(detail)
            uname = (detail.uploader_username or "").strip()
            dname = (detail.uploader_display_name or "").strip()
            avatar = (detail.uploader_avatar_url or "").strip()
            if not uname or (not dname and not avatar):
                return
            detail_site = detect_site_from_url(detail.page_url)
            async with url_profile_lock:
                backfill_key = (detail_site, uname.lower() if uname.isascii() else uname)
                if dname and backfill_key not in backfilled_uploaders:
                    await self.repo.update_videos_uploader_display_name(detail_site, uname, dname)
                    backfilled_uploaders.add(backfill_key)
                changed = False
                if dname and url_profile_names.get(uname) != dname:
                    url_profile_names[uname] = dname
                    changed = True
                if avatar and url_profile_avatars.get(uname) != avatar:
                    url_profile_avatars[uname] = avatar
                    changed = True
                if changed:
                    updated_job = await self.repo.merge_job_params(
                        job_id,
                        {"profile_avatars": dict(url_profile_avatars), "profile_names": dict(url_profile_names)},
                    )
                    if updated_job:
                        self.events.broadcast("job_updated", updated_job)

        if item_ids and not ctx.cancel_event.is_set():
            await self._run_download_upload_pipeline(
                job_id,
                item_ids,
                settings,
                ctx,
                auto_upload=auto_upload,
                redownload=redownload,
                preferred_qualities=qualities,
                item_preferred_qualities=item_qualities or None,
                parse_specs=parse_specs,
                include_keywords=include_kw,
                exclude_keywords=exclude_kw,
                on_detail_parsed=_handle_url_detail_parsed,
                require_detail_for_skipped=on_detail_parsed is not None,
                uploader_display_names=url_profile_names,
            )

    async def _exec_update_check(
        self,
        job_id: int,
        params: Dict[str, Any],
        settings: RuntimeSettings,
        ctx: TaskHttpContext,
        *,
        auto_download: bool,
        targets: Optional[List[Dict[str, Any]]] = None,
    ) -> None:
        rescan = params.get("resume_mode") == "rescan"
        auto_upload = _effective_auto_upload(params, settings)
        historical_items = await self.repo.list_job_items(job_id) if auto_download and rescan else []
        existing_keys = {_item_key(item["viewkey"], item["page_url"]) for item in historical_items}
        target_ids = params.get("target_ids")
        if targets is None:
            targets = await self._update_check_targets(params)

        pending_upload_ids: List[int] = []
        if auto_download and auto_upload and not target_ids:
            # Reconcile files left behind by a previous cancelled/failed upload
            # instead of silently skipping them forever via the dedup ledger.
            cleared_ghosts = 0

            def check_pending(batch: List[Dict[str, Any]]) -> Tuple[List[Dict[str, Any]], List[str]]:
                present, missing = [], []
                for video in batch:
                    local_path = str(video.get("local_path") or "").strip()
                    if local_path and Path(local_path).is_file():
                        present.append(video)
                    elif video.get("viewkey"):
                        missing.append(str(video["viewkey"]))
                return present, missing

            # Rotate whole windows even if no upload succeeded in the preceding job.
            valid_pending: List[Dict[str, Any]] = []
            cursor = self._pending_upload_cursor
            for _ in range(5):
                pending_videos = await self.repo.list_pending_upload_videos(limit=100, after=cursor)
                if not pending_videos and cursor is not None:
                    cursor = None
                    pending_videos = await self.repo.list_pending_upload_videos(limit=100)
                valid_pending, missing_vkeys = await asyncio.to_thread(check_pending, pending_videos)
                if ctx.cancel_event.is_set():
                    return
                if missing_vkeys:
                    cleared_ghosts += await self.repo.clear_missing_pending_uploads(missing_vkeys)
                if not valid_pending and cursor is not None:
                    cursor = None
                    continue
                if not missing_vkeys or len(pending_videos) < 100:
                    break
            self._pending_upload_cursor = (
                (pending_videos[-1]["queued_at"], pending_videos[-1]["viewkey"])
                if len(pending_videos) == 100 else None
            )

            if cleared_ghosts:
                self.events.emit_log(
                    "WARNING",
                    f"检测到 {cleared_ghosts} 条待补传记录的本地文件已不存在，已清理待传标记。",
                    job_id=job_id,
                )

            pending_specs = [
                {
                    "site": normalize_site(video.get("site") or ("xhamster" if is_xhamster_url(video.get("video_page_url")) else "pornhub")),
                    "viewkey": str(video.get("viewkey") or ""),
                    "title": str(video.get("title") or ""),
                    "uploader": str(video.get("uploader") or ""),
                    "target_type": str(video.get("target_type") or "model"),
                    "page_url": safe_video_page_url(video.get("video_page_url"), normalize_site(video.get("site")), video["viewkey"]),
                    "quality": str(video.get("quality") or ""),
                    "status": "pending",
                    "local_path": str(video.get("local_path") or "").strip(),
                    "bytes_total": int(video.get("file_size") or 0),
                    "upload_requested": True,
                    "published_at": str(video.get("published_at") or "").strip(),
                    "duration_seconds": int(video.get("duration_seconds") or 0),
                }
                for video in valid_pending
                if video["viewkey"] not in existing_keys
            ]
            if pending_specs:
                for row in await self._add_job_items_batch(job_id, pending_specs):
                    pending_upload_ids.append(int(row["id"]))
                    existing_keys.add(row["viewkey"])
            del pending_videos, valid_pending, pending_specs
            if pending_upload_ids:
                refreshed_pending = await self.repo.recalculate_job_counts(job_id)
                if refreshed_pending:
                    self.events.broadcast("job_updated", refreshed_pending)
                self.events.emit_log(
                    "INFO",
                    f"检测到 {len(pending_upload_ids)} 个已下载未上传视频，纳入本次补偿上传。",
                    job_id=job_id,
                )

        if not targets and not pending_upload_ids and not historical_items:
            self.events.emit_log("WARNING", "追更列表为空或没有已启用的目标。", job_id=job_id)
            return

        known_vkeys = set(existing_keys)
        discovered_vkeys: Set[str] = set()
        new_by_target: Dict[str, int] = {}
        new_item_ids: List[int] = []
        item_qual_map: Dict[int, Optional[Set[str]]] = dict.fromkeys(pending_upload_ids)
        check_notes: List[str] = []
        target_error_count = 0
        target_by_new_key: Dict[str, int] = {}
        scanned_new_targets: Set[int] = set()
        checked_gaps: Set[int] = set()

        target_concurrency = max(1, min(6, int(getattr(settings, "update_target_concurrency", 2) or 1)))
        raw_scan_mode = str(params.get("scan_mode") or getattr(settings, "update_scan_mode", "catch_up") or "catch_up").strip().lower()
        full_scan = raw_scan_mode == "full"
        if targets:
            mode_label = "全量翻页" if full_scan else "智能衔接"
            self.events.emit_log(
                "INFO",
                f"开始检查 {len(targets)} 个追更目标的更新（{mode_label}，目标并发 {target_concurrency}）...",
                job_id=job_id,
            )

        completed_targets = 0
        target_sem = asyncio.Semaphore(target_concurrency)
        # Preserve original target ordering when emitting check notes / creating job items.
        ordered_outcomes: List[Optional[Dict[str, Any]]] = [None] * len(targets)

        async def _scan_one_target(target_idx: int, target: Dict[str, Any]) -> None:
            nonlocal completed_targets, target_error_count
            async with target_sem:
                if ctx.cancel_event.is_set():
                    return
                if target_idx > 0 and settings.page_delay_max > 0:
                    delay_lo = max(0.0, float(settings.page_delay_min))
                    delay_hi = max(delay_lo, float(settings.page_delay_max))
                    try:
                        await until_stopped(
                            asyncio.sleep(random.uniform(delay_lo, delay_hi)),
                            ctx.cancel_event,
                        )
                    except StopRequested:
                        return
                tid = int(target["id"])
                tsite = normalize_site(target.get("site"))
                uname = target["username"]
                utype = target["target_type"]
                is_self_col = utype == "liked" or (tsite == "xhamster" and utype == "favorites")
                if utype == "liked":
                    display = "Liked Videos"
                    display_label = "Liked Videos"
                    default_uploader = "My_Liked"
                elif tsite == "xhamster" and utype == "favorites":
                    display = "xHamster Favorites"
                    display_label = (target.get("display_name") or "").strip() or "xHamster Favorites"
                    default_uploader = "My_Favorites"
                else:
                    display = uname
                    display_label = (target.get("display_name") or "").strip() or uname
                    default_uploader = uname
                orig_utype = utype
                orig_default_uploader = default_uploader
                qual_set = _quality_set(target.get("preferred_quality") or settings.preferred_quality)

                self.events.emit_scan_status(
                    job_id,
                    {
                        "mode": "targets",
                        "scanned": completed_targets,
                        "total": len(targets),
                        "current_target": display_label,
                        "found_new": sum(new_by_target.values()),
                    },
                )

                async def _save_profile(
                    url: str,
                    display_name: str,
                    target_id: int = tid,
                ) -> None:
                    await self.repo.update_target_profile(
                        target_id,
                        avatar_url=url,
                        display_name=display_name,
                    )

                async def _sync_canonical_target(
                    canon_type: str,
                    canon_user: str,
                    target_id: int = tid,
                ) -> None:
                    nonlocal uname, utype, display, default_uploader
                    if is_self_col or uname == "_currentUser_":
                        return
                    prev_uname, prev_utype = uname, utype
                    try:
                        await self.repo.update_target(
                            target_id,
                            {"username": canon_user, "target_type": canon_type},
                        )
                        uname, utype = canon_user, canon_type
                        display = canon_user
                        default_uploader = canon_user
                        self.events.broadcast("overview_changed", {})
                        self.events.emit_log(
                            "INFO",
                            f"目标 '{prev_uname}' ({prev_utype}) 已重定向至新标识 '{canon_user}' ({canon_type})，已自动更新监控目标及历史归属。",
                            job_id=job_id,
                        )
                    except sqlite3.IntegrityError:
                        uname, utype = canon_user, canon_type
                        display = canon_user
                        default_uploader = canon_user
                        self.events.emit_log(
                            "WARNING",
                            f"目标 '{prev_uname}' 已重定向至 '{canon_user}' ({canon_type})，但监控列表中已存在同名目标，未自动覆盖（请清理重复目标）。",
                            job_id=job_id,
                        )

                list_url = build_target_list_url(uname if uname != "_currentUser_" else None, utype, site=tsite)
                page_errors: List[str] = []
                previous_error = str(target.get("last_error") or "")
                # A prior pass may have saved videos before and after a failed page.
                # That new overlap must not cause us to stop before the gap next time.
                # However, if page 1 itself failed with 0 new videos saved (e.g. a transient
                # 403), there is no gap behind a saved head — keep catch_up enabled so we
                # don't trigger a full historical rescan across every affected target.
                first_error = previous_error.removeprefix("[PornHub 扫描] ").removeprefix("[xHamster 扫描] ")
                only_page1_failed = (
                    first_error.startswith("列表第 1 页:")
                    and "；" not in previous_error
                    and int(target.get("last_new_count") or 0) == 0
                )
                needs_rescan = (auto_download and bool(target.get("download_gap"))) or (
                    bool(previous_error)
                    and "基线" not in previous_error
                    and not only_page1_failed
                )
                try:
                    listed, details = await self._scan_target_with_details(
                        job_id,
                        ctx=ctx,
                        list_url=list_url,
                        target_type=utype,
                        settings=settings,
                        site=tsite,
                        catch_up=(not full_scan and not needs_rescan and not (auto_download and rescan and historical_items)),
                        skip_vkeys=known_vkeys,
                        lookup_skipped=self.repo.get_known_viewkeys,
                        preferred_qualities=qual_set,
                        uploader_hint=(default_uploader, utype),
                        on_profile=_save_profile,
                        on_canonical_target=_sync_canonical_target if not is_self_col else None,
                        on_scan_error=page_errors.append,
                    )
                except Exception as err:
                    target_error_count += 1
                    await self.repo.mark_target_checked(tid, 0, error=str(err), new_viewkeys=[])
                    self.events.emit_log("WARNING", f"检查 '{display}' 失败: {err}", job_id=job_id)
                    completed_targets += 1
                    self.events.emit_scan_status(
                        job_id,
                        {
                            "mode": "targets",
                            "scanned": completed_targets,
                            "total": len(targets),
                            "current_target": display_label,
                            "found_new": sum(new_by_target.values()),
                        },
                    )
                    return

                if ctx.cancel_event.is_set():
                    return
                if listed:
                    self.events.emit_log(
                        "INFO", f"目标 '{display}' 列表发现 {len(listed)} 个候选，详情解析结束。", job_id=job_id,
                    )
                canonical_known = await self.repo.get_known_viewkeys(d.viewkey for d in details)
                candidates = [
                    d for d in details
                    if not d.viewkey or (d.viewkey not in known_vkeys and d.viewkey not in canonical_known and d.viewkey not in discovered_vkeys)
                ]
                missing_details = [d for d in candidates if d.error == "404 无效/已删除视频"]
                if missing_details:
                    self.events.emit_log(
                        "WARNING", f"目标 '{display}' 跳过 {len(missing_details)} 个详情页 404 的视频。", job_id=job_id,
                    )
                    candidates = [d for d in candidates if d.error != "404 无效/已删除视频"]
                valid_new = [d for d in candidates if d.download_url and d.viewkey and not d.error]
                valid_new.sort(key=lambda d: (d.page_num, d.item_num))
                discovered_vkeys.update(d.viewkey for d in valid_new)
                detail_failures = self._detail_failures(candidates)
                errors = list(page_errors)
                if detail_failures:
                    errors.append(f"{len(detail_failures)} 个视频解析失败")
                if errors:
                    target_error_count += 1
                if auto_download:
                    if valid_new:
                        scanned_new_targets.add(tid)
                        target_by_new_key.update((d.viewkey, tid) for d in valid_new)
                    if rescan and historical_items:
                        uploader_names = {orig_default_uploader.lower(), default_uploader.lower()}
                        target_types = {orig_utype, utype}
                        for hist in historical_items:
                            hvkey = str(hist.get("viewkey") or "").strip()
                            if (
                                hvkey
                                and hist.get("status") in {"failed", "cancelled", "pending", "downloading", "remuxing"}
                                and _item_site(hist) == tsite
                                and str(hist.get("uploader") or "").strip().lower() in uploader_names
                                and str(hist.get("target_type") or "") in target_types
                            ):
                                target_by_new_key.setdefault(hvkey, tid)
                    if target.get("download_gap") and not errors:
                        checked_gaps.add(tid)
                await self.repo.mark_target_checked(
                    tid,
                    len(valid_new),
                    error="；".join(errors[:3]),
                    new_viewkeys=[d.viewkey for d in valid_new],
                )

                folder = _target_folder_name(uname, utype, site=tsite)
                if valid_new:
                    new_by_target[folder] = new_by_target.get(folder, 0) + len(valid_new)

                completed_targets += 1
                self.events.emit_scan_status(
                    job_id,
                    {
                        "mode": "targets",
                        "scanned": completed_targets,
                        "total": len(targets),
                        "current_target": display_label,
                        "found_new": sum(new_by_target.values()),
                    },
                )

                if valid_new or detail_failures:
                    ordered_outcomes[target_idx] = {
                        "site": tsite,
                        "uname": uname,
                        "default_uploader": default_uploader,
                        "utype": utype,
                        "display": display,
                        "qual_set": qual_set,
                        "candidates": candidates,
                        "valid_new": valid_new,
                    }

        if targets:
            if target_concurrency == 1:
                for target_idx, target in enumerate(targets):
                    if ctx.cancel_event.is_set():
                        break
                    await _scan_one_target(target_idx, target)
            else:
                scans = [asyncio.create_task(_scan_one_target(idx, target)) for idx, target in enumerate(targets)]
                try:
                    await until_stopped(asyncio.gather(*scans), ctx.cancel_event)
                finally:
                    for scan in scans:
                        if not scan.done():
                            scan.cancel()
                    await asyncio.gather(*scans, return_exceptions=True)

        for idx in range(len(ordered_outcomes)):
            outcome = ordered_outcomes[idx]
            ordered_outcomes[idx] = None
            if outcome is None or ctx.cancel_event.is_set():
                continue
            tsite = outcome["site"]
            default_uploader = outcome["default_uploader"]
            utype = outcome["utype"]
            display = outcome["display"]
            qual_set = outcome["qual_set"]
            candidates = outcome["candidates"]
            valid_new = outcome["valid_new"]
            if auto_download:
                created = await self._create_items_from_details(
                    job_id,
                    [d for d in candidates if d.viewkey not in discovered_vkeys or (d.download_url and not d.error)],
                    default_uploader=default_uploader,
                    default_type=utype,
                    group_by_uploader=False,
                    upload_requested=auto_upload,
                    site=tsite,
                    seen_item_keys=existing_keys,
                )
                new_item_ids.extend(created)
                for cid in created:
                    item_qual_map[cid] = qual_set
            elif valid_new:
                lines = [f"**{display}** 发现 {len(valid_new)} 个新视频："]
                for i, d in enumerate(valid_new, start=1):
                    if i % 64 == 0:
                        await asyncio.sleep(0)
                        if ctx.cancel_event.is_set():
                            break
                    qual_tag = f" ({d.quality})" if d.quality else ""
                    lines.append(f"{i}. {d.title}{qual_tag} - {d.page_url}")
                    self.events.emit_log(
                        "INFO",
                        f"[发现更新] {display} #{i}: {d.title}{qual_tag} - {d.page_url}",
                        job_id=job_id,
                    )
                check_notes.append("\n".join(lines))

        del ordered_outcomes
        outcome = candidates = valid_new = None
        known_vkeys.clear()
        discovered_vkeys.clear()
        self.events.broadcast("overview_changed", {})

        if target_error_count > 0:
            message = f"{target_error_count} 个目标检查失败，可查看目标列表或实时日志"
            await self.repo.update_job(job_id, error_message=message)
            self.events.emit_log("WARNING", message, job_id=job_id)

        if ctx.cancel_event.is_set():
            if auto_download and (scanned_new_targets or target_by_new_key):
                await self.repo.reconcile_download_gaps(
                    job_id,
                    target_by_new_key,
                    checked_gaps,
                    allow_clear=False,
                    extra_incomplete=scanned_new_targets,
                )
            return

        if auto_download:
            resumed_ids, parse_specs, resumed_qualities = await self._prepare_resume_items(historical_items, params, settings)
            del historical_items, existing_keys
            item_qual_map.update(resumed_qualities)
            pipeline_item_ids = [*resumed_ids, *pending_upload_ids, *new_item_ids]
            if pipeline_item_ids:
                self.events.clear_scan_status(job_id)
                await self._release_idle_http_sessions(ctx)
                await reclaim_memory(self.repo.db)
                auto_display_names = {
                    str(t.get("username") or "").strip(): str(t.get("display_name") or "").strip()
                    for t in targets
                    if str(t.get("username") or "").strip() and str(t.get("display_name") or "").strip()
                }
                uploaded_by, failed_urls_by = await self._run_download_upload_pipeline(
                    job_id,
                    pipeline_item_ids,
                    settings,
                    ctx,
                    auto_upload=auto_upload,
                    redownload=bool(params.get("redownload", False)),
                    preferred_qualities=_quality_set(settings.preferred_quality),
                    item_preferred_qualities=item_qual_map,
                    parse_specs=parse_specs or None,
                    uploader_display_names=auto_display_names,
                )
                if target_by_new_key or checked_gaps:
                    await self.repo.reconcile_download_gaps(
                        job_id,
                        target_by_new_key,
                        checked_gaps,
                        allow_clear=not ctx.cancel_event.is_set(),
                    )
                if not ctx.cancel_event.is_set():
                    if pending_upload_ids and not new_item_ids:
                        self.events.emit_log(
                            "INFO",
                            f"已补偿上传 {len(pending_upload_ids)} 个历史本地文件。",
                            job_id=job_id,
                        )
                    title, body = build_auto_update_report(new_by_target, uploaded_by, failed_urls_by)
                    ok, msg = await until_stopped(send_serverchan(title, body, settings), ctx.cancel_event)
                    if settings.serverchan_enabled:
                        self.events.emit_log("INFO" if ok else "WARNING", f"ServerChan 通知: {msg}", job_id=job_id)
            else:
                if checked_gaps:
                    await self.repo.reconcile_download_gaps(job_id, target_by_new_key, checked_gaps)
                if target_error_count == 0:
                    self.events.emit_log("INFO", "本次自动追更未发现新视频。", job_id=job_id)
                if settings.notify_if_no_updates and target_error_count == 0:
                    await until_stopped(send_serverchan(
                        "PH-DL 自动追更：无新内容",
                        f"本次共检查 {len(targets)} 个目标，均无更新。",
                        settings,
                    ), ctx.cancel_event)
        else:
            total_found = sum(new_by_target.values())
            await self.repo.update_job(job_id, total_items=total_found, done_items=total_found)
            if total_found > 0:
                self.events.emit_log(
                    "INFO",
                    f"仅检查更新完成：共发现 {total_found} 个新视频（未下载，如需下载请在「自动追更」执行全量追更）。",
                    job_id=job_id,
                )
            elif target_error_count == 0:
                self.events.emit_log(
                    "INFO",
                    f"仅检查更新完成：共检查 {len(targets)} 个目标，暂未发现新视频。",
                    job_id=job_id,
                )
            if check_notes:
                await until_stopped(
                    send_serverchan("PH-DL 更新检查汇总", "\n\n---\n\n".join(check_notes), settings), ctx.cancel_event,
                )
            elif settings.notify_if_no_updates and target_error_count == 0:
                await until_stopped(send_serverchan(
                    "PH-DL 更新检查：无新内容",
                    f"本次共检查 {len(targets)} 个目标，均无更新。",
                    settings,
                ), ctx.cancel_event)

    async def _exec_baseline_sync(
        self,
        job_id: int,
        params: Dict[str, Any],
        settings: RuntimeSettings,
        ctx: TaskHttpContext,
    ) -> None:
        """Scan a target's videos and record viewkeys as baseline without downloading."""
        target_id = params.get("target_id")
        target = await self.repo.get_target(int(target_id)) if target_id else None
        if not target:
            await self.repo.update_job(job_id, error_message="基线初始化失败：目标不存在")
            self.events.emit_log("ERROR", "基线初始化失败：目标不存在。", job_id=job_id)
            return

        tsite = normalize_site(target.get("site"))
        site_ctx = self._ctx_for_site(ctx, tsite)
        uname = target["username"]
        utype = target["target_type"]
        is_self_col = utype == "liked" or (tsite == "xhamster" and utype == "favorites")
        pages_spec = (params.get("pages") or "").strip() or None
        list_url = build_target_list_url(uname if uname != "_currentUser_" else None, utype, site=tsite)

        target_display_name = (target.get("display_name") or "").strip()

        async def _save_profile(url: str, display_name: str) -> None:
            nonlocal target_display_name
            if (display_name or "").strip():
                target_display_name = display_name.strip()
            await self.repo.update_target_profile(
                int(target["id"]),
                avatar_url=url,
                display_name=display_name,
            )

        async def _sync_baseline_canonical(canon_type: str, canon_user: str) -> None:
            nonlocal uname, utype
            if is_self_col or uname == "_currentUser_":
                return
            prev_uname, prev_utype = uname, utype
            try:
                await self.repo.update_target(
                    int(target["id"]),
                    {"username": canon_user, "target_type": canon_type},
                )
                uname, utype = canon_user, canon_type
                self.events.broadcast("overview_changed", {})
                self.events.emit_log(
                    "INFO",
                    f"目标 '{prev_uname}' ({prev_utype}) 已重定向至新标识 '{canon_user}' ({canon_type})，已自动更新监控目标及历史归属。",
                    job_id=job_id,
                )
            except sqlite3.IntegrityError:
                uname, utype = canon_user, canon_type
                self.events.emit_log(
                    "WARNING",
                    f"目标 '{prev_uname}' 已重定向至 '{canon_user}' ({canon_type})，但监控列表中已存在同名目标，未自动覆盖。",
                    job_id=job_id,
                )

        if utype == "liked":
            target_label = "Liked Videos"
            default_uploader = "My_Liked"
        elif tsite == "xhamster" and utype == "favorites":
            target_label = (target.get("display_name") or "").strip() or "xHamster Favorites"
            default_uploader = "My_Favorites"
        else:
            target_label = (target.get("display_name") or "").strip() or uname
            default_uploader = uname

        def _emit_baseline_page_progress(page_num: int, _page_total: int, found_count: int) -> None:
            self.events.emit_scan_status(
                job_id,
                {
                    "mode": "baseline",
                    "current_target": target_label,
                    "page": int(page_num),
                    "found_videos": int(found_count),
                },
            )

        _emit_baseline_page_progress(1, 0, 0)

        page_errors: List[str] = []
        scan_kwargs: Dict[str, Any] = {
            "target_type": utype,
            "pages_spec": pages_spec,
            "delay_min": settings.page_delay_min,
            "delay_max": settings.page_delay_max,
            "page_concurrency": settings.max_concurrent_list_pages,
            "timeout": settings.request_timeout,
            "profile_username": uname,
            "on_profile": _save_profile,
            "on_page_progress": _emit_baseline_page_progress,
            "on_error": page_errors.append,
        }
        if not is_self_col:
            scan_kwargs["on_canonical_target"] = _sync_baseline_canonical
        listed = await scan_list_pages(
            site_ctx,
            list_url,
            settings.selectors,
            **scan_kwargs,
        )

        batch_records = []
        for lv in listed:
            if ctx.cancel_event.is_set():
                break
            batch_records.append(
                {
                    "site": tsite,
                    "viewkey": lv.viewkey,
                    "title": lv.title,
                    "uploader": default_uploader if is_self_col else uname,
                    "uploader_display_name": "" if is_self_col else target_display_name,
                    "target_type": utype,
                    "video_page_url": safe_video_page_url(lv.url, tsite, lv.viewkey),
                    "status": "baseline",
                    "published_at": lv.published_at,
                    "duration_seconds": lv.duration_seconds,
                }
            )
        count = await self.repo.upsert_videos_batch(batch_records)

        error = f"{len(page_errors)} 页基线未扫描完成：{page_errors[0]}" if page_errors else ""
        if not ctx.cancel_event.is_set():
            await self.repo.mark_target_checked(int(target["id"]), 0, error=error, new_viewkeys=[])
        await self.repo.update_job(job_id, total_items=count, done_items=count, error_message=error)
        self.events.emit_log("WARNING" if error else "INFO", f"目标 '{uname}' 已登记 {count} 个历史视频。{error}", job_id=job_id)

    async def _exec_enrich_metadata(
        self,
        job_id: int,
        params: Dict[str, Any],
        settings: RuntimeSettings,
        ctx: TaskHttpContext,
    ) -> None:
        limit = int(params.get("limit") or 0)
        resumed = params.get("resume_mode") == "enrich"
        site_filter = params.get("site") or ""
        finished = 0
        if resumed:
            await self.repo.reconcile_metadata_job_items(job_id)
            previous = await self.repo.recalculate_job_counts(job_id)
            if previous:
                finished = previous["done_items"] + previous["skipped_items"]
            self.events.broadcast("job_items_changed", {"job_id": job_id})
        remaining = await self.repo.count_baseline_metadata_candidates(
            site_filter, resume_job_id=job_id if resumed else None,
        )
        if limit > 0:
            remaining = min(remaining, max(0, limit - finished))
        if not remaining:
            self.events.emit_log("INFO", "没有需要补全元数据的基线视频。", job_id=job_id)
            return

        total = finished + remaining
        self.events.emit_log(
            "INFO", f"开始补全 {remaining} 条基线视频的画质和文件大小...", job_id=job_id,
        )
        created_job = await self.repo.update_job(job_id, status="running", total_items=total)
        if created_job:
            self.events.broadcast("job_updated", created_job)

        def _candidate_site(candidate: Dict[str, Any]) -> str:
            return normalize_site(
                candidate.get("site")
                or ("xhamster" if is_xhamster_url(candidate.get("video_page_url")) else "pornhub")
            )

        async def _batches() -> AsyncIterator[Tuple[int, List[Dict[str, Any]], Dict[str, int]]]:
            # Retry already-materialized items first. Separate cursors keep an
            # older, not-yet-created row from being skipped after a later retry.
            processed = 0
            for existing in ((True, False) if resumed else (False,)):
                cursor = None
                while processed < remaining and not ctx.cancel_event.is_set():
                    candidates = await self.repo.list_baseline_metadata_candidates(
                        limit=min(300, remaining - processed), site=site_filter,
                        resume_job_id=job_id if resumed else None, after=cursor, existing_only=existing,
                    )
                    if not candidates or ctx.cancel_event.is_set():
                        break
                    cursor = (candidates[-1]["created_at"], candidates[-1]["viewkey"])
                    if existing:
                        item_ids = {row["viewkey"]: int(row["item_id"]) for row in candidates}
                    else:
                        item_specs = [
                            {
                                "site": _candidate_site(candidate),
                                "viewkey": candidate["viewkey"],
                                "title": candidate.get("title") or "",
                                "uploader": candidate.get("uploader") or "",
                                "target_type": candidate.get("target_type") or "model",
                                "page_url": candidate.get("video_page_url") or "",
                                "quality": candidate.get("quality") or "",
                                "status": "pending",
                            }
                            for candidate in candidates
                        ]
                        inserted = await self.repo.add_job_items_batch(job_id, item_specs, return_ids_only=True)
                        item_ids = {row["viewkey"]: int(row["id"]) for row in inserted}
                        del item_specs, inserted
                        self.events.broadcast("job_items_changed", {"job_id": job_id})
                    for offset in range(0, len(candidates), chunk_size):
                        if ctx.cancel_event.is_set():
                            return
                        yield processed + offset, candidates[offset:offset + chunk_size], item_ids
                    processed += len(candidates)
                    del candidates, item_ids

        size_limit = max(1, min(20, settings.max_concurrent_video_details))
        size_sem = asyncio.Semaphore(size_limit)

        async def _probe(
            size_session: aiohttp.ClientSession,
            candidate: Dict[str, Any],
            detail: VideoDetail,
            csite: str,
        ):
            if csite == "xhamster" or is_hls_url(detail.download_url or ""):
                return candidate, detail, None, False, True, 0
            async with size_sem:
                if ctx.cancel_event.is_set():
                    return candidate, detail, None, True, False, 0
                site_cookie = self._ctx_for_site(ctx, csite).cookie_string()
                status_out: List[int] = []
                try:
                    size = await until_stopped(
                        probe_download_size(
                            size_session,
                            detail.download_url or "",
                            referer_url=detail.referer_url or detail.page_url,
                            cookie_str=site_cookie,
                            proxy_url=settings.normalized_proxy,
                            timeout=settings.request_timeout,
                            site=csite,
                            status_out=status_out,
                        ),
                        ctx.cancel_event,
                    )
                except StopRequested:
                    return candidate, detail, None, True, False, 0
                probe_status = status_out[-1] if status_out else 0
                return candidate, detail, size, False, False, probe_status

        chunk_size = max(20, min(50, int(settings.max_concurrent_video_details) * 2))
        detail_failures = 0
        size_failures = 0
        skipped_count = 0
        completed_count = 0

        timeout = aiohttp.ClientTimeout(total=25.0, connect=10.0, sock_read=20.0)
        connector, _ = create_aiohttp_connector(
            settings.normalized_proxy,
            limit=size_limit,
            limit_per_host=size_limit,
            keepalive_timeout=20.0,
        )
        async with aiohttp.ClientSession(
            timeout=timeout, connector=connector, cookie_jar=aiohttp.DummyCookieJar(),
        ) as size_session:
            async for start, batch, item_ids in _batches():
                by_site_batch: Dict[str, List[Tuple[str, int, int]]] = defaultdict(list)
                for idx, candidate in enumerate(batch):
                    csite = _candidate_site(candidate)
                    by_site_batch[csite].append((candidate["video_page_url"], 0, start + idx + 1))
                details: List[VideoDetail] = []
                for csite, c_items in by_site_batch.items():
                    details.extend(
                        await fetch_video_details_batch(
                            self._ctx_for_site(ctx, csite),
                            c_items,
                            settings.selectors,
                            concurrency=settings.max_concurrent_video_details,
                            skip_dom=True,
                            xh_preferred_codec=settings.xh_preferred_codec,
                            timeout=settings.request_timeout,
                        )
                    )
                if ctx.cancel_event.is_set():
                    break
                detail_by_viewkey = {
                    detail.viewkey: detail for detail in details if detail.viewkey
                }

                ready: List[Tuple[Dict[str, Any], VideoDetail, str]] = []
                updates: List[Dict[str, Any]] = []
                for candidate in batch:
                    csite = _candidate_site(candidate)
                    detail = detail_by_viewkey.get(candidate["viewkey"])
                    if detail is not None and detail.error == "操作已取消":
                        continue
                    if detail is not None and (detail.filtered_out or (not detail.download_url and detail.error == "404 无效/已删除视频")):
                        skipped_count += 1
                        updates.append({
                            "item_id": item_ids[candidate["viewkey"]], "viewkey": candidate["viewkey"],
                            "status": "skipped", "error_message": detail.error or "已跳过",
                            "mark_unavailable": True,
                        })
                        continue
                    if detail is None or not detail.download_url:
                        detail_failures += 1
                        error = detail.error if detail else "详情页未返回结果"
                        updates.append({
                            "item_id": item_ids[candidate["viewkey"]], "viewkey": candidate["viewkey"],
                            "status": "failed", "error_message": error or "没有可用媒体地址",
                        })
                        continue
                    ready.append((candidate, detail, csite))

                if ctx.cancel_event.is_set():
                    break

                if ready:
                    probe_results = await asyncio.gather(
                        *[
                            _probe(size_session, candidate, detail, csite)
                            for candidate, detail, csite in ready
                        ]
                    )
                    for candidate, detail, file_size, cancelled, is_hls, probe_status in probe_results:
                        if cancelled or ctx.cancel_event.is_set():
                            continue
                        quality_val = (detail.quality or "").strip()
                        if is_hls:
                            item_ok = bool(quality_val)
                            status_val = "done" if item_ok else "failed"
                            err_msg = "" if item_ok else "无法解析视频画质"
                            if item_ok:
                                completed_count += 1
                            else:
                                detail_failures += 1
                        elif file_size:
                            status_val = "done"
                            err_msg = ""
                            completed_count += 1
                        elif probe_status in {404, 410} and quality_val:
                            status_val = "skipped"
                            err_msg = f"画质已保存，但源站媒体文件已失效 (HTTP {probe_status})"
                            skipped_count += 1
                        else:
                            status_val = "failed"
                            err_msg = "画质已保存，但无法确认媒体文件大小"
                            size_failures += 1
                        updates.append({
                            "item_id": item_ids[candidate["viewkey"]], "viewkey": candidate["viewkey"],
                            "quality": quality_val, "file_size": max(0, int(file_size or 0)),
                            "published_at": (detail.published_at or "").strip(),
                            "duration_seconds": max(0, int(detail.duration_seconds or 0)),
                            "status": status_val, "error_message": err_msg,
                            "mark_unavailable": status_val == "skipped",
                        })

                if ctx.cancel_event.is_set():
                    break

                await self.repo.apply_baseline_metadata_batch(updates)
                refreshed = await self.repo.recalculate_job_counts(job_id, minimum_total=total)
                if refreshed and not ctx.cancel_event.is_set():
                    self.events.broadcast("job_updated", refreshed)
                    self.events.broadcast("job_items_changed", {"job_id": job_id})

        if ctx.cancel_event.is_set():
            self.events.emit_log(
                "INFO",
                f"元数据补全已取消：已完成 {completed_count} 条，其余条目已批量取消。",
                job_id=job_id,
            )
            return

        skipped_part = f"，跳过 {skipped_count} 条" if skipped_count else ""
        self.events.emit_log(
            "INFO",
            f"元数据补全完成：成功 {completed_count} 条{skipped_part}，"
            f"详情失败 {detail_failures} 条，大小获取失败 {size_failures} 条。",
            job_id=job_id,
        )

    def _existing_temp_size(self, temp_path_str: str) -> int:
        if not temp_path_str:
            return 0
        try:
            p = Path(temp_path_str)
            if p.is_symlink() or not is_within_directory(p, self.env.temp_dir):
                return 0
            if p.is_file():
                size = p.stat().st_size
                checkpoint = read_download_checkpoint(p) if p.name.endswith(".mp4.tmp") else None
                if checkpoint and checkpoint.completed_ranges is not None:
                    return checkpoint.saved_bytes(size)
                return size
            if p.is_dir():
                total = 0
                for child in p.iterdir():
                    if child.name.startswith("seg_") and child.suffix == ".tmp":
                        continue
                    if (
                        not child.is_symlink()
                        and child.is_file()
                        and child.name not in {"manifest.json", "manifest.json.tmp", "invalid-stream.mp4"}
                        and not child.name.endswith(".ytdl")
                    ):
                        with contextlib.suppress(OSError):
                            total += child.stat().st_size
                return total
        except OSError:
            pass
        return 0

    def _existing_local_file(
        self, local_path: str, min_size: int, expected_size: Optional[int],
    ) -> Optional[Tuple[Path, int]]:
        if local_path:
            path = Path(local_path)
            with contextlib.suppress(OSError, RuntimeError):
                if not path.is_symlink() and is_within_directory(path, self.env.downloads_dir) and is_valid_video_file(
                    path, min_size, expected_size,
                ):
                    return path, path.stat().st_size
        return None

    def _retry_checkpoint(self, item: Dict[str, Any]) -> Tuple[str, int]:
        temp_path = item.get("temp_path") or ""
        if temp_path:
            part = Path(temp_path)
            with contextlib.suppress(OSError, RuntimeError):
                if part.name.endswith((".mp4.tmp", ".hls")):
                    size = self._existing_temp_size(temp_path)
                    if size > 0:
                        return temp_path, size
        if item["viewkey"]:
            site = _item_site(item)
            folder = _target_folder_name(
                item.get("uploader"), item.get("target_type") or "model", site=site, page_url=item.get("page_url")
            )
            parent = self.env.temp_dir / "xHamster" / folder if site == "xhamster" else self.env.temp_dir / folder
            base_name = video_filename_base(item.get("title") or "", item["viewkey"])
            fmt = str(item.get("video_format") or "").strip().lower()
            if fmt == "hls":
                suffixes: Tuple[str, ...] = (".hls",)
            elif fmt == "mp4":
                suffixes = (".mp4.tmp",)
            else:
                suffixes = (".hls", ".mp4.tmp") if is_hls_url(item.get("download_url")) else (".mp4.tmp", ".hls")
            for suffix in suffixes:
                candidate = str(parent / f"{base_name}{suffix}")
                size = self._existing_temp_size(candidate)
                if size > 0:
                    return candidate, size
        return "", 0

    def _resume_item_resets(self, items: List[Dict[str, Any]]) -> Dict[int, Dict[str, Any]]:
        resets = {}
        for item in items:
            temp_path, tmp_size = self._retry_checkpoint(item)
            resets[int(item["id"])] = {"temp_path": temp_path, "bytes_downloaded": tmp_size}
        return resets

    async def _prepare_resume_items(
        self, rows: List[Dict[str, Any]], params: Dict[str, Any], settings: RuntimeSettings,
    ) -> Tuple[List[int], Dict[int, _PendingParseSpec], Dict[int, Optional[Set[str]]]]:
        pending = [item for item in rows if item["status"] == "pending"]
        if not pending:
            return [], {}, {}
        await asyncio.to_thread(pending.sort, key=lambda it: not self._existing_temp_size(it["temp_path"]))
        quality_option = params.get("quality")
        qualities = _quality_set(settings.preferred_quality if quality_option is None else quality_option)
        target_qual_by_pair: Dict[Tuple[str, str, str], Optional[Set[str]]] = {}
        target_qual_by_user: Dict[Tuple[str, str], Optional[Set[str]]] = {}
        if quality_option is None:
            for t in await self.repo.list_targets():
                q_set = _quality_set(t.get("preferred_quality"))
                if not q_set:
                    continue
                s_low = normalize_site(t.get("site"))
                u_low = str(t.get("username") or "").strip().lower()
                t_low = str(t.get("target_type") or "model").strip().lower()
                if t_low == "liked":
                    target_qual_by_pair[(s_low, "my_liked", "liked")] = q_set
                    target_qual_by_pair[(s_low, "_currentuser_", "liked")] = q_set
                elif s_low == "xhamster" and t_low == "favorites":
                    target_qual_by_pair[(s_low, "my_favorites", "favorites")] = q_set
                    target_qual_by_pair[(s_low, "_currentuser_", "favorites")] = q_set
                else:
                    target_qual_by_pair[(s_low, u_low, t_low)] = q_set
                    if t_low not in {"favorites", "liked"} and (s_low, u_low) not in target_qual_by_user:
                        target_qual_by_user[(s_low, u_low)] = q_set

        def _item_default_qualities(item: Dict[str, Any], item_site: str) -> Optional[Set[str]]:
            if quality_option is not None:
                return qualities
            u_low = str(item.get("uploader") or "").strip().lower()
            t_low = str(item.get("target_type") or "model").strip().lower()
            if (item_site, u_low, t_low) in target_qual_by_pair:
                return target_qual_by_pair[(item_site, u_low, t_low)]
            if t_low not in {"favorites", "liked"} and (item_site, u_low) in target_qual_by_user:
                return target_qual_by_user[(item_site, u_low)]
            return qualities


        item_ids = []
        parse_specs: Dict[int, _PendingParseSpec] = {}
        item_qualities: Dict[int, Optional[Set[str]]] = {}
        from_urls = bool(params.get("urls"))
        for idx, item in enumerate(pending, start=1):
            iid = int(item["id"])
            item_ids.append(iid)
            site = _item_site(item)
            previous_quality = normalized_quality(item.get("quality") or "")
            item_qualities[iid] = _item_default_qualities(item, site) or (
                {previous_quality} if previous_quality and quality_option is None else None
            )
            if item.get("download_url") or not item.get("page_url"):
                continue
            if item.get("local_path") and await asyncio.to_thread(
                self._existing_local_file, item["local_path"], settings.min_file_size_bytes,
                item.get("bytes_total") or None,
            ):
                continue
            uploader = item.get("uploader") or ""
            target_type = item.get("target_type") or ("creator" if site == "xhamster" else "model")
            parse_specs[iid] = _PendingParseSpec(
                item_id=iid,
                page_url=item["page_url"],
                page_num=0,
                item_num=idx,
                default_uploader=uploader,
                default_type=target_type,
                group_by_uploader=from_urls and bool(params.get("group_by_uploader", True)),
                uploader_hint=(uploader, target_type) if uploader and not from_urls else None,
                site=site,
            )
        return item_ids, parse_specs, item_qualities

    async def _exec_resume_job_items(
        self,
        job_id: int,
        params: Dict[str, Any],
        settings: RuntimeSettings,
        ctx: TaskHttpContext,
    ) -> None:
        item_ids, parse_specs, item_qualities = await self._prepare_resume_items(
            await self.repo.list_job_items(job_id, status="pending"), params, settings,
        )
        self.events.emit_log(
            "INFO",
            f"已入队 {len(item_ids)} 条重试/续传项"
            + (f"（其中 {len(parse_specs)} 条按需流式解析）" if parse_specs else "")
            + "，开始下载与上传...",
            job_id=job_id,
        )
        url_linkage_handler = self._url_creator_linkage_handler(job_id, params, settings, ctx) if params.get("urls") else None
        await self._run_download_upload_pipeline(
            job_id,
            item_ids,
            settings,
            ctx,
            auto_upload=_effective_auto_upload(params, settings),
            redownload=bool(params.get("redownload")),
            item_preferred_qualities=item_qualities,
            parse_specs=parse_specs or None,
            include_keywords=_split_csv_set(params.get("keywords"), lower=True),
            exclude_keywords=_split_csv_set(params.get("exclude_keywords"), lower=True),
            on_detail_parsed=url_linkage_handler,
            require_detail_for_skipped=url_linkage_handler is not None,
        )

    async def _exec_retry_items(
        self,
        job_id: int,
        params: Dict[str, Any],
        settings: RuntimeSettings,
        ctx: TaskHttpContext,
    ) -> None:
        source_job_id = int(params.get("source_job_id") or 0)
        source_items = await self.repo.list_job_items(source_job_id)
        retryable = [
            item for item in source_items
            if item["status"] in {"failed", "cancelled", "pending", "downloading", "remuxing", "downloaded", "uploading"}
        ]
        if not retryable:
            self.events.emit_log("INFO", f"源任务 #{source_job_id} 没有可重试/续传的条目。", job_id=job_id)
            return

        checkpoints = await asyncio.to_thread(self._resume_item_resets, retryable)
        retryable.sort(key=lambda item: not checkpoints[int(item["id"])]["bytes_downloaded"])
        auto_upload = _effective_auto_upload(params, settings)
        seen: Set[str] = set()
        item_specs: List[Dict[str, Any]] = []
        for old in retryable:
            key = _item_key(old["viewkey"], old["page_url"])
            if key in seen:
                continue
            seen.add(key)
            opt_in = old.get("upload_requested")
            wanted_upload = auto_upload and (bool(opt_in) if opt_in is not None else params.get("auto_upload") is True)
            cancelled = ctx.cancel_event.is_set()
            item_specs.append({
                **old,
                "site": _item_site(old),
                "referer_url": old["referer_url"] or old["page_url"],
                "bytes_downloaded": 0,
                **checkpoints[int(old["id"])],
                "upload_requested": wanted_upload,
                "status": "cancelled" if cancelled else "pending",
                "error_message": "已取消" if cancelled else "",
            })

        await self._add_job_items_batch(job_id, item_specs)
        updated_job = await self.repo.recalculate_job_counts(job_id)
        if updated_job:
            self.events.broadcast("job_updated", updated_job)
        del source_items, retryable, checkpoints, item_specs
        await self._exec_resume_job_items(job_id, params, settings, ctx)

    async def _exec_resume_temp(
        self,
        job_id: int,
        params: Dict[str, Any],
        settings: RuntimeSettings,
        ctx: TaskHttpContext,
    ) -> None:
        rescan = params.get("resume_mode") == "rescan"
        historical_items = await self.repo.list_job_items(job_id) if rescan else []
        handled = {item["viewkey"] for item in historical_items}
        item_ids, parse_specs, preferred_by_item = await self._prepare_resume_items(historical_items, params, settings)
        del historical_items
        temp_files = await asyncio.to_thread(self.list_temp_files)
        if not temp_files and not item_ids:
            self.events.emit_log("INFO", "没有找到可续传的临时文件。", job_id=job_id)
            return

        auto_upload = _effective_auto_upload(params, settings) and (rescan or settings.uploader_enabled)
        # Prefer a checkpoint with an identity record over an older orphan for the same video.
        temp_files.sort(key=lambda tf: (not tf["verified_checkpoint"], -tf["size_bytes"]))
        for tf in temp_files:
            vkey = tf["viewkey"]
            if not vkey or vkey in handled:
                continue
            handled.add(vkey)
            prior = await self.repo.find_temp_job_item(vkey, tf["path"]) or {}
            original_opt_in = prior.get("upload_requested")
            if original_opt_in is None:
                try:
                    original_opt_in = json.loads(prior.get("params_json") or "{}").get("auto_upload") is True
                except (ValueError, AttributeError):
                    original_opt_in = False
            tf_site = normalize_site(prior.get("site") or tf.get("site") or "pornhub")
            folder = tf["folder"]
            is_temp_xh_short = False
            if tf_site == "xhamster":
                base_folder = folder
                if folder.lower().endswith("/shorts"):
                    base_folder = folder[:-len("/shorts")]
                    is_temp_xh_short = True
                utype = "favorites" if base_folder.lower() == "my_favorites" else "creator"
                uploader = "My_Favorites" if utype == "favorites" else base_folder
            else:
                utype = "favorites" if folder.lower().endswith("_favorites") else ("liked" if folder.lower() == "my_liked_videos" else "model")
                uploader = folder[:-len("_favorites")] if utype == "favorites" else folder
            title = prior.get("title") or tf["name"].rsplit("[", 1)[0].strip() or vkey
            raw_prior_url = prior.get("page_url")
            if not raw_prior_url and is_temp_xh_short:
                page_url = build_xhamster_short_page_url(vkey)
            else:
                page_url = safe_video_page_url(raw_prior_url, tf_site, vkey)
            quality = tf["quality"] or prior.get("quality") or ""
            row = await self.repo.add_job_item(
                job_id,
                site=tf_site,
                viewkey=vkey,
                title=title,
                uploader=prior.get("uploader") or uploader,
                target_type=prior.get("target_type") or utype,
                page_url=page_url,
                download_url=prior.get("download_url") or "",
                referer_url=prior.get("referer_url") or page_url,
                quality=quality,
                temp_path=tf["path"],
                bytes_downloaded=int(tf.get("size_bytes") or 0),
                upload_requested=auto_upload and bool(original_opt_in),
                published_at=str(prior.get("published_at") or ""),
                duration_seconds=int(prior.get("duration_seconds") or 0),
            )
            item_ids.append(int(row["id"]))
            wanted_quality = normalized_quality(quality)
            preferred_by_item[int(row["id"])] = {wanted_quality} if wanted_quality else _quality_set(settings.preferred_quality)
            self.events.broadcast("item_updated", row)

        updated_job = await self.repo.recalculate_job_counts(job_id)
        if updated_job:
            self.events.broadcast("job_updated", updated_job)
        if item_ids:
            await self._run_download_upload_pipeline(
                job_id,
                item_ids,
                settings,
                ctx,
                auto_upload=auto_upload,
                redownload=False,
                item_preferred_qualities=preferred_by_item,
                parse_specs=parse_specs or None,
            )

    # ------------------------------------------------------------------
    # Disk / Residual temp file inspection
    # ------------------------------------------------------------------
    def _infer_temp_site(self, path: Path) -> str:
        try:
            rel_parts = path.resolve().relative_to(self.env.temp_dir.resolve()).parts
            if rel_parts and rel_parts[0].lower() == "xhamster":
                return "xhamster"
        except (OSError, ValueError):
            pass
        return "pornhub"

    def _infer_temp_folder(self, path: Path) -> str:
        try:
            rel_parts = list(path.resolve().relative_to(self.env.temp_dir.resolve()).parts[:-1])
            if rel_parts and rel_parts[0].lower() == "xhamster":
                rel_parts = rel_parts[1:]
            if rel_parts:
                return "/".join(rel_parts)
        except (OSError, ValueError):
            pass
        return path.parent.name

    def _iter_temp_artifacts(self) -> Tuple[List[Path], List[Path]]:
        """Scan temp_dir for *.mp4.tmp files and *.hls dirs without descending into *.hls segment folders."""
        mp4_tmps: List[Path] = []
        hls_dirs: List[Path] = []
        root = self.env.temp_dir
        if not root.exists():
            return mp4_tmps, hls_dirs
        stack: List[Tuple[Path, int]] = [(root, 0)]
        max_depth = 4
        while stack:
            current, depth = stack.pop()
            try:
                with os.scandir(current) as it:
                    entries = list(it)
            except OSError:
                continue
            for entry in entries:
                try:
                    if entry.is_symlink():
                        continue
                    name = entry.name
                    if entry.is_dir(follow_symlinks=False):
                        if name.endswith(".hls"):
                            hls_dirs.append(Path(entry.path))
                        elif depth < max_depth:
                            stack.append((Path(entry.path), depth + 1))
                    elif name.endswith(".mp4.tmp") and entry.is_file(follow_symlinks=False):
                        mp4_tmps.append(Path(entry.path))
                except OSError:
                    continue
        mp4_tmps.sort()
        hls_dirs.sort()
        return mp4_tmps, hls_dirs

    def _hls_dir_has_segments(self, hls_dir: Path) -> bool:
        try:
            with os.scandir(hls_dir) as it:
                for entry in it:
                    name = entry.name
                    if (
                        (name.startswith("seg_") and name.endswith(".tmp"))
                        or name in {"manifest.json", "manifest.json.tmp", "invalid-stream.mp4"}
                        or name.endswith(".ytdl")
                    ):
                        continue
                    try:
                        if entry.is_symlink() or not entry.is_file(follow_symlinks=False):
                            continue
                        if entry.stat(follow_symlinks=False).st_size > 0:
                            return True
                    except OSError:
                        continue
        except OSError:
            return False
        return False

    def count_temp_files(self) -> int:
        now = time.monotonic()
        cached = getattr(self, "_temp_count_cache", None)
        if cached is not None and (now - cached[0]) < 1.5:
            return cached[1]
        mp4_tmps, hls_dirs = self._iter_temp_artifacts()
        count = 0
        for tmp in mp4_tmps:
            try:
                st = tmp.stat()
                if st.st_size <= 0:
                    continue
                vkey = extract_viewkey_from_url(tmp.name) or ""
                if not vkey and "[" in tmp.stem and "]" in tmp.stem:
                    vkey = tmp.stem.rsplit("[", 1)[1].split("]", 1)[0]
                checkpoint = read_download_checkpoint(tmp)
                if checkpoint and checkpoint.viewkey != vkey:
                    checkpoint = None
                saved_size = st.st_size
                if checkpoint and checkpoint.completed_ranges is not None:
                    saved_size = checkpoint.saved_bytes(saved_size)
                    if not saved_size:
                        continue
                count += 1
            except OSError:
                continue
        for hls_dir in hls_dirs:
            if self._hls_dir_has_segments(hls_dir):
                count += 1
        self._temp_count_cache = (time.monotonic(), count)
        return count

    def list_temp_files(self) -> List[Dict[str, Any]]:
        results: List[Dict[str, Any]] = []
        mp4_tmps, hls_dirs = self._iter_temp_artifacts()
        for tmp in mp4_tmps:
            try:
                if tmp.is_symlink() or not tmp.is_file():
                    continue
                st = tmp.stat()
                if st.st_size <= 0:
                    continue
                vkey = extract_viewkey_from_url(tmp.name) or ""
                if not vkey and "[" in tmp.stem and "]" in tmp.stem:
                    vkey = tmp.stem.rsplit("[", 1)[1].split("]", 1)[0]
                checkpoint = read_download_checkpoint(tmp)
                if checkpoint and checkpoint.viewkey != vkey:
                    checkpoint = None
                saved_size = st.st_size
                if checkpoint and checkpoint.completed_ranges is not None:
                    saved_size = checkpoint.saved_bytes(saved_size)
                    if not saved_size:
                        continue
                results.append(
                    {
                        "site": self._infer_temp_site(tmp),
                        "name": tmp.name,
                        "folder": self._infer_temp_folder(tmp),
                        "viewkey": vkey,
                        "size_bytes": saved_size,
                        "path": str(tmp),
                        "quality": checkpoint.quality if checkpoint else "",
                        "verified_checkpoint": bool(checkpoint and checkpoint.etag and st.st_size <= checkpoint.total),
                    }
                )
            except OSError:
                continue
        for hls_dir in hls_dirs:
            try:
                if hls_dir.is_symlink() or not hls_dir.is_dir():
                    continue
                total_size = self._existing_temp_size(str(hls_dir))
                if total_size <= 0:
                    continue
                vkey = ""
                quality = ""
                verified = False
                meta = _read_hls_manifest(hls_dir)
                if meta:
                    vkey = str(meta.get("viewkey") or "").strip()
                    raw_q = str(meta.get("quality") or "").strip()
                    quality = f"{raw_q}p" if raw_q.isdigit() else raw_q
                    verified = bool(vkey)
                if not vkey and "[" in hls_dir.stem and "]" in hls_dir.stem:
                    vkey = hls_dir.stem.rsplit("[", 1)[1].split("]", 1)[0]
                results.append(
                    {
                        "site": self._infer_temp_site(hls_dir),
                        "name": hls_dir.name,
                        "folder": self._infer_temp_folder(hls_dir),
                        "viewkey": vkey,
                        "size_bytes": total_size,
                        "path": str(hls_dir),
                        "quality": quality,
                        "verified_checkpoint": verified,
                    }
                )
            except OSError:
                continue
        self._temp_count_cache = (time.monotonic(), len(results))
        return results

    def clear_temp_files(self) -> int:
        mp4_tmps, hls_dirs = self._iter_temp_artifacts()
        removed = 0
        for tmp in mp4_tmps:
            with contextlib.suppress(OSError):
                tmp.unlink(missing_ok=True)
                remove_download_checkpoint(tmp)
                removed += 1
        for hls_dir in hls_dirs:
            if not hls_dir.is_symlink() and hls_dir.is_dir():
                with contextlib.suppress(OSError):
                    shutil.rmtree(hls_dir)
                    removed += 1
        self._temp_count_cache = None
        return removed

    async def clear_idle_temp_files(self) -> int:
        async with self._queue_lock:
            if self._current_job_id is not None:
                raise TempFilesInUse(f"任务 #{self._current_job_id} 正在运行，请先停止后再清理临时文件")
            owner = await self.repo.queued_checkpoint_owner()
            if owner is not None:
                raise TempFilesInUse(f"续传或重试任务 #{owner} 已排队，请先取消排队再清理临时文件")
            cleanup = asyncio.create_task(asyncio.to_thread(self.clear_temp_files))
            try:
                return await asyncio.shield(cleanup)
            except asyncio.CancelledError:
                await asyncio.gather(cleanup, return_exceptions=True)
                raise
