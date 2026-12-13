"""Copy batches with rclone and verify remote contents before local cleanup."""

from __future__ import annotations

import asyncio
import contextlib
import ctypes
import hashlib
import json
import os
import re
import shlex
import tempfile
import time
from collections import deque
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, AsyncIterator, Awaitable, Callable, Coroutine, Dict, List, Optional, Set, Tuple, TypeVar

from ..cancel import StopRequested, until_stopped
from ..config import RuntimeSettings
from .filename import is_valid_video_file
from .subprocesses import run_bounded_process

_T = TypeVar("_T")
FileSnapshot = Tuple[int, int, int, int, int]
UploadProgressCallback = Callable[[str, int, int, float, str], None]  # (viewkey, bytes_sent, total, speed_bps, phase)
UploadVerifiedCallback = Callable[[str, FileSnapshot, str, str], Awaitable[None]]  # (viewkey, snapshot, remote_path, remote_dir)


_MIB = 1024 * 1024
_GIB = 1024 * _MIB
_UPLOAD_SPEED_WINDOW_SECONDS = 8.0
_UPLOAD_SPEED_MIN_SPAN_SECONDS = 4.0
_UPLOAD_BUFFER_BUDGET = 256 * _MIB
_UPLOAD_BUFFER_BUDGET_MIN = 64 * _MIB
_UPLOAD_BUFFER_BUDGET_MAX = 4096 * _MIB
_CGROUP_UNLIMITED_THRESHOLD = 1 << 60


def _parse_cgroup_memory_file(path: Path) -> Optional[int]:
    try:
        text = path.read_text(encoding="utf-8", errors="ignore").strip()
    except OSError:
        return None
    if not text or text.lower() == "max":
        return None
    try:
        value = int(text)
    except ValueError:
        return None
    if 0 < value < _CGROUP_UNLIMITED_THRESHOLD:
        return value
    return None


def _collect_cgroup_ancestor_limits(base: Path, rel_path: str, filename: str) -> List[int]:
    limits: List[int] = []
    try:
        resolved_base = base.resolve()
        rel_clean = rel_path.lstrip("/")
        current = (resolved_base / rel_clean).resolve() if rel_clean else resolved_base
    except OSError:
        return limits
    if not current.is_relative_to(resolved_base):
        return limits
    for _ in range(32):
        val = _parse_cgroup_memory_file(current / filename)
        if val is not None:
            limits.append(val)
        if current == resolved_base or current.parent == current:
            break
        current = current.parent
    return limits


def _read_cgroup_memory_limit_bytes(
    proc_cgroup: Path = Path("/proc/self/cgroup"),
    cgroup_root: Path = Path("/sys/fs/cgroup"),
) -> Optional[int]:
    limits: List[int] = []
    v2_root_limit = _parse_cgroup_memory_file(cgroup_root / "memory.max")
    if v2_root_limit is not None:
        limits.append(v2_root_limit)
    v1_base = cgroup_root / "memory"
    v1_root_limit = _parse_cgroup_memory_file(v1_base / "memory.limit_in_bytes")
    if v1_root_limit is not None:
        limits.append(v1_root_limit)
    try:
        cgroup_text = proc_cgroup.read_text(encoding="utf-8", errors="ignore")
    except OSError:
        cgroup_text = ""
    for line in cgroup_text.splitlines():
        parts = line.split(":", 2)
        if len(parts) != 3:
            continue
        hierarchy_id, controllers, rel_path = parts
        if hierarchy_id == "0" and not controllers:
            limits.extend(_collect_cgroup_ancestor_limits(cgroup_root, rel_path, "memory.max"))
        elif "memory" in controllers.split(","):
            limits.extend(_collect_cgroup_ancestor_limits(v1_base, rel_path, "memory.limit_in_bytes"))
    return min(limits) if limits else None


def _read_host_memory_bytes(proc_meminfo: Path = Path("/proc/meminfo")) -> Optional[int]:
    try:
        text = proc_meminfo.read_text(encoding="utf-8", errors="ignore")
    except OSError:
        text = ""
    if text:
        match = re.search(r"^MemTotal:\s+(\d+)\s*kB\b", text, re.M | re.I)
        if match:
            total = int(match.group(1)) * 1024
            if total > 0:
                return total
    if hasattr(os, "sysconf"):
        with contextlib.suppress(OSError, ValueError):
            page_size = int(os.sysconf("SC_PAGE_SIZE"))
            phys_pages = int(os.sysconf("SC_PHYS_PAGES"))
            if page_size > 0 and phys_pages > 0:
                return page_size * phys_pages
    if os.name == "nt":
        with contextlib.suppress(Exception):
            class _MemoryStatusEx(ctypes.Structure):
                _fields_ = [
                    ("dwLength", ctypes.c_ulong),
                    ("dwMemoryLoad", ctypes.c_ulong),
                    ("ullTotalPhys", ctypes.c_ulonglong),
                    ("ullAvailPhys", ctypes.c_ulonglong),
                    ("ullTotalPageFile", ctypes.c_ulonglong),
                    ("ullAvailPageFile", ctypes.c_ulonglong),
                    ("ullTotalVirtual", ctypes.c_ulonglong),
                    ("ullAvailVirtual", ctypes.c_ulonglong),
                    ("ullAvailExtendedVirtual", ctypes.c_ulonglong),
                ]

            stat = _MemoryStatusEx()
            stat.dwLength = ctypes.sizeof(_MemoryStatusEx)
            if ctypes.windll.kernel32.GlobalMemoryStatusEx(ctypes.byref(stat)) and stat.ullTotalPhys > 0:
                return int(stat.ullTotalPhys)
    return None


def detect_available_memory_bytes() -> Optional[int]:
    """Return effective container or host memory in bytes, honoring cgroup limits."""
    host_bytes = _read_host_memory_bytes()
    cgroup_bytes = _read_cgroup_memory_limit_bytes()
    candidates = [v for v in (host_bytes, cgroup_bytes) if v is not None and v > 0]
    return min(candidates) if candidates else None


def parse_upload_buffer_budget_override(raw: Optional[str]) -> Optional[int]:
    """Parse ``PHDL_UPLOAD_BUFFER_BUDGET_MB`` (plain MiB number or rclone size like ``512Mi``/``1Gi``)."""
    text = str(raw or "").strip()
    if not text or text.lower() in {"auto", "0", "off", "none"}:
        return None
    if re.fullmatch(r"[0-9]+(?:\.[0-9]+)?", text):
        if len(text) > 20:
            return None
        parsed = int(float(text) * _MIB)
    else:
        parsed = _rclone_size_bytes(text, 0)
    if parsed <= 0:
        return None
    return max(_UPLOAD_BUFFER_BUDGET_MIN, min(_UPLOAD_BUFFER_BUDGET_MAX, parsed))


def resolve_upload_buffer_budget(
    override: Optional[str] = None,
    *,
    memory_bytes: Optional[int] = None,
) -> int:
    """Resolve the shared rclone upload buffer budget in bytes.

    Uses ``override`` / ``PHDL_UPLOAD_BUFFER_BUDGET_MB`` when set; otherwise scales
    conservatively with available container/host RAM (accounting for kernel-reserved
    memory so nominal 2G/4G/6G/8G hosts land in the expected tier):
      - <= 1.5 GiB or unknown -> 256 MiB
      - ~2 GiB (>= 1.75 GiB)  -> 384 MiB
      - ~4 GiB (>= 3.25 GiB)  -> 512 MiB
      - ~6 GiB (>= 5.00 GiB)  -> 768 MiB
      - >= 8 GiB (>= 7.00 GiB)-> 1024 MiB
    """
    raw = str(override).strip() if override is not None and str(override).strip() else os.environ.get("PHDL_UPLOAD_BUFFER_BUDGET_MB", "")
    forced = parse_upload_buffer_budget_override(raw)
    if forced is not None:
        return forced
    mem = memory_bytes if memory_bytes is not None else detect_available_memory_bytes()
    if mem is None or mem < int(1.75 * _GIB):
        return _UPLOAD_BUFFER_BUDGET
    if mem < int(3.25 * _GIB):
        return 384 * _MIB
    if mem < int(5.0 * _GIB):
        return 512 * _MIB
    if mem < int(7.0 * _GIB):
        return 768 * _MIB
    return 1024 * _MIB


def _positive_float(value: Any) -> float:
    return float(value) if isinstance(value, (int, float)) and not isinstance(value, bool) and value > 0 else 0.0


@dataclass
class UploadSessionCache:
    """Per-job cache avoiding repeated `rclone listremotes` and `rclone mkdir` calls."""

    remote_type: Optional[str] = None
    remote_type_checked: bool = False
    remote_types: Dict[str, Optional[str]] = field(default_factory=dict)
    created_remote_dirs: Set[str] = field(default_factory=set)
    _lock: asyncio.Lock = field(default_factory=asyncio.Lock, repr=False)
    budget: Optional[UploadBudget] = None
    remote_buffer_options: Dict[str, Dict[str, str]] = field(default_factory=dict)
    hash_sem: Optional[asyncio.Semaphore] = field(default=None, repr=False)

    cancel_event: Optional[asyncio.Event] = field(default=None, repr=False)
    remote_type_tasks: Dict[str, asyncio.Task[Optional[str]]] = field(default_factory=dict, repr=False)
    buffer_option_tasks: Dict[str, asyncio.Task[Dict[str, str]]] = field(default_factory=dict, repr=False)
    mkdir_tasks: Dict[str, asyncio.Task[Tuple[int, str, str]]] = field(default_factory=dict, repr=False)

    async def initialize(
        self,
        tasks: Dict[str, asyncio.Task[_T]],
        key: str,
        start: Callable[[], Awaitable[_T]],
        stop: Optional[asyncio.Event],
        *,
        cached: Optional[Callable[[], Tuple[bool, _T]]] = None,
    ) -> _T:
        def finished(task: asyncio.Task[_T]) -> None:
            if tasks.get(key) is task:
                del tasks[key]
            if not task.cancelled():
                task.exception()  # The last waiter may already have stopped.

        if stop is not None and stop.is_set():
            raise StopRequested
        async with self._lock:
            if cached is not None:
                hit, value = cached()
                if hit:
                    return value
            task = tasks.get(key)
            if task is None:
                task = asyncio.create_task(start())
                tasks[key] = task
                task.add_done_callback(finished)
        if stop is None:
            return await asyncio.shield(task)
        return await until_stopped(asyncio.shield(task), stop)

    async def drain_initializers(self) -> None:
        tasks = [*self.remote_type_tasks.values(), *self.buffer_option_tasks.values(), *self.mkdir_tasks.values()]
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)


class UploadBudget:
    """FIFO reservations shared by the copy subprocesses of all upload workers."""

    def __init__(self, transfers: int, max_bytes: int = _UPLOAD_BUFFER_BUDGET) -> None:
        self._transfers = transfers
        self._max_bytes = max(1, int(max_bytes))
        self._in_use = 0
        self._used_bytes = 0
        self._waiting: deque[object] = deque()
        self._changed = asyncio.Event()

    @property
    def max_bytes(self) -> int:
        return self._max_bytes

    def _wake_waiters(self) -> None:
        self._changed.set()
        self._changed = asyncio.Event()

    @contextlib.asynccontextmanager
    async def reserve(
        self,
        requested: int,
        bytes_per_file: int,
        stop: Optional[asyncio.Event],
        *,
        on_wait: Optional[Callable[[], None]] = None,
    ) -> AsyncIterator[int]:
        waiter = object()
        self._waiting.append(waiter)
        granted = 0
        notified_wait = False
        # An unusually large transfer consumes the entire budget and runs alone.
        weight = min(max(1, bytes_per_file), self._max_bytes)
        try:
            while not granted:
                if stop is not None and stop.is_set():
                    raise StopRequested
                if self._waiting[0] is waiter:
                    granted = min(requested, self._transfers - self._in_use, (self._max_bytes - self._used_bytes) // weight)
                    if granted:
                        self._waiting.popleft()
                        self._in_use += granted
                        self._used_bytes += granted * weight
                        self._wake_waiters()
                        break
                if not notified_wait and on_wait is not None:
                    notified_wait = True
                    on_wait()
                if stop is None:
                    await self._changed.wait()
                else:
                    await until_stopped(self._changed.wait(), stop)
            yield granted
        finally:
            if granted:
                self._in_use -= granted
                self._used_bytes -= granted * weight
            else:
                self._waiting.remove(waiter)
            self._wake_waiters()


def parse_rclone_json_line(line: str) -> Optional[Dict[str, Any]]:
    text = (line or "").strip()
    if not text or not text.startswith("{"):
        return None
    try:
        data = json.loads(text)
    except (ValueError, RecursionError):
        return None
    return data if isinstance(data, dict) else None


@dataclass
class UploadBatchResult:
    uploaded_viewkeys: List[str] = field(default_factory=list)
    failed_viewkeys: List[str] = field(default_factory=list)
    remote_dir: str = ""
    error: str = ""
    fatal_limit_error: str = ""
    verified_sources: Dict[str, FileSnapshot] = field(default_factory=dict)
    remote_paths: Dict[str, str] = field(default_factory=dict)


_GENERIC_RCLONE_EXACT = frozenset(
    {
        "fatal error received - not attempting retries",
        "not attempting retries",
    }
)
_GENERIC_RCLONE_PREFIXES = (
    "fatal error received",
    "cancelling sync due to fatal error",
)


def summarize_rclone_error(
    raw_lines: List[str],
    *,
    rc: int = 1,
    remote_type: Optional[str] = None,
    action: str = "copy",
) -> Tuple[str, str]:
    """Return ``(human_error, fatal_limit_error)`` from rclone stderr/JSON error lines.

    Strips generic trailing lines such as ``Fatal error received - not attempting retries`` so
    the underlying backend cause is surfaced, and flags remote-wide quota/upload-limit errors
    that should pause the remaining items in the current job.
    """
    cleaned = [str(line or "").strip() for line in raw_lines if str(line or "").strip()]
    joined_lower = "\n".join(cleaned).lower()
    rtype = (remote_type or "").strip().lower()

    user_rate_limited = "userratelimitexceeded" in joined_lower or "user rate limit exceeded" in joined_lower
    if "upload limit" in joined_lower or (user_rate_limited and (rc == 7 or "fatal error" in joined_lower)):
        msg = "已达到 Google Drive 每日 750GB 上传上限（请等待配额恢复或切换网盘后重试）"
        return msg, msg

    if (
        "storagequotaexceeded" in joined_lower
        or "storage quota has been exceeded" in joined_lower
        or "quota exceeded" in joined_lower
        or "insufficient storage" in joined_lower
        or "space is full" in joined_lower
        or "file_space_not_enough" in joined_lower
    ):
        label = "Google Drive" if rtype == "drive" else "远端网盘"
        msg = f"{label}存储空间已满，无法继续上传（本地文件已保留）"
        return msg, msg

    informative: List[str] = []
    for line in cleaned:
        low = line.lower()
        if low in _GENERIC_RCLONE_EXACT or any(low.startswith(p) for p in _GENERIC_RCLONE_PREFIXES):
            continue
        informative.append(line)

    if informative:
        chosen = informative[-1]
        if "last error was:" in chosen.lower():
            idx = chosen.lower().rfind("last error was:")
            tail = chosen[idx + len("last error was:") :].strip()
            if tail:
                chosen = tail
        if rtype == "drive" and rc == 7 and "rate limit" in chosen.lower():
            msg = "已达到 Google Drive 每日 750GB 上传上限（请等待配额恢复或切换网盘后重试）"
            return msg, msg
        return chosen, ""

    if rtype == "drive" and rc == 7:
        msg = "Google Drive 返回致命错误（通常为每日 750GB 上传上限或网盘空间已满），已保留本地文件"
        return msg, msg

    if cleaned:
        return cleaned[-1], ""
    return f"rclone {action} 返回 {rc}", ""


def classify_rclone_limit_kind(fatal_limit_error: str) -> str:
    """Classify a fatal limit message into ``'storage_full'``, ``'upload_limit'``, or ``''``."""
    text = (fatal_limit_error or "").strip().lower()
    if not text:
        return ""
    if (
        "存储空间已满" in text
        or "storagequotaexceeded" in text
        or "storage quota" in text
        or "insufficient storage" in text
        or "space is full" in text
        or "file_space_not_enough" in text
    ):
        return "storage_full"
    return "upload_limit"


def file_snapshot(path: Path) -> Optional[FileSnapshot]:
    try:
        if path.is_symlink() or not path.is_file():
            return None
        info = path.stat()
    except OSError:
        return None
    return info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns


def delete_verified_source(path: Path, snapshot: Optional[FileSnapshot]) -> bool:
    if snapshot is None or file_snapshot(path) != snapshot:
        return False
    try:
        path.unlink()
        return True
    except OSError:
        return False


async def _run_cmd(
    cmd: List[str],
    *,
    timeout: Optional[float] = None,
    cancel_event: Optional[asyncio.Event] = None,
    on_stderr_line: Optional[Callable[[str], None]] = None,
    on_stdout_chunk: Optional[Callable[[bytes], None]] = None,
) -> Tuple[int, str, str]:
    env = os.environ.copy()
    env.setdefault("GOGC", "50")
    env.setdefault("GOMEMLIMIT", "256MiB")

    def filter_line(text: str) -> Optional[str]:
        with contextlib.suppress(Exception):
            if on_stderr_line is not None:
                on_stderr_line(text)
        parsed = parse_rclone_json_line(text)
        if parsed is None:
            return text
        if isinstance(parsed.get("stats"), dict):
            return None
        if str(parsed.get("level") or "").lower() in {"error", "critical", "fatal", "warning"}:
            return str(parsed.get("msg") or "").strip()
        return None

    is_upload_transfer = len(cmd) >= 2 and cmd[1] in {"copy", "copyto"}
    try:
        rc, out, err = await run_bounded_process(
            cmd, timeout=timeout, cancel_event=cancel_event, env=env,
            capture_stdout=len(cmd) < 2 or cmd[1] not in {"copy", "copyto", "mkdir"},
            filter_stderr=filter_line if on_stderr_line is not None else None,
            consume_stdout=on_stdout_chunk,
            track_upload_net=is_upload_transfer,
        )
    except FileNotFoundError as err:
        return 127, "", f"找不到可执行文件: {err}"
    except Exception as err:
        return 1, "", f"{type(err).__name__}: {err}"

    if rc == 130:
        err = f"{err}\nrclone 执行已取消".strip()
    elif rc == 124:
        err = f"{err}\nrclone 执行超时（{timeout}s）".strip()
    return rc, out, err


def _parse_listremotes_long(output: str) -> Dict[str, str]:
    """Parse `rclone listremotes --long` output into {remote_name: backend_type}."""
    mapping: Dict[str, str] = {}
    for line in (output or "").splitlines():
        parts = line.strip().split()
        if not parts:
            continue
        name = parts[0].rstrip(":")
        if not name or name.lower() == "name" or set(name) == {"-"}:
            continue
        rtype = parts[1].strip().lower() if len(parts) >= 2 else ""
        mapping[name] = rtype
    return mapping


_RCLONE_BOOL_FLAGS = frozenset(
    {
        "--use-mmap", "--fast-list", "--no-gzip-encoding", "--disable-http2",
        "--checksum", "--size-only", "--ignore-existing", "--ignore-size", "--ignore-times",
        "--update", "--no-traverse", "--drive-stop-on-upload-limit", "--drive-acknowledge-abuse",
        "--drive-use-trash", "--drive-server-side-across-configs",
    }
)
_RCLONE_BOOL_VALUES = frozenset({"true", "false", "1", "0", "t", "f"})
_RCLONE_NUMBER = r"[0-9]{1,12}(?:\.[0-9]{1,6})?"
_RCLONE_SIZE = rf"(?:off|{_RCLONE_NUMBER}(?:[bkmgtpe]|[kmgtpe]i?b|[kmgtpe]i)?)"
_RCLONE_RATE = rf"{_RCLONE_SIZE}(?::{_RCLONE_SIZE})?"
_RCLONE_RATE_TIME = r"(?:(?:Mon|Tue|Wed|Thu|Fri|Sat|Sun)-)?(?:[01][0-9]|2[0-3]):[0-5][0-9]"
_RCLONE_VALUE_PATTERNS = {
    **dict.fromkeys((
        "--buffer-size", "--multi-thread-cutoff", "--drive-chunk-size", "--drive-upload-cutoff",
        "--s3-chunk-size", "--s3-upload-cutoff", "--onedrive-chunk-size", "--dropbox-chunk-size",
        "--pikpak-chunk-size", "--sftp-chunk-size",
    ), re.compile(_RCLONE_SIZE, re.I)),
    **dict.fromkeys((
        "--transfers", "--checkers", "--tpslimit-burst", "--low-level-retries", "--retries",
        "--multi-thread-streams", "--max-backlog", "--drive-pacer-burst", "--s3-upload-concurrency",
        "--pikpak-upload-concurrency", "--webdav-concurrency", "--sftp-concurrency",
    ), re.compile(r"[0-9]{1,9}")),
    **dict.fromkeys((
        "--retries-sleep", "--timeout", "--contimeout", "--drive-pacer-min-sleep", "--sftp-idle-timeout",
    ), re.compile(rf"(?:0|(?:{_RCLONE_NUMBER}(?:ns|us|µs|ms|s|m|h|d|w|M|y))+)")),
    "--tpslimit": re.compile(_RCLONE_NUMBER),
    "--bwlimit": re.compile(rf"(?:{_RCLONE_RATE}|{_RCLONE_RATE_TIME},{_RCLONE_RATE}(?:\s+{_RCLONE_RATE_TIME},{_RCLONE_RATE})*)", re.I),
    "--order-by": re.compile(r"(?:name|size|modtime|random)(?:,(?:ascending|descending|mixed(?:,[0-9]{1,3})?))?", re.I),
    "--user-agent": re.compile(r"[^\x00-\x1f\x7f]{1,512}"),
}


def parse_safe_rclone_extra_flags(
    raw: str, *, blocked: frozenset[str] = frozenset(), strict: bool = False,
) -> List[str]:
    """Accept typed tuning options only. Ignore unsupported values in legacy settings."""
    try:
        tokens = shlex.split(raw or "")
    except ValueError as err:
        if strict:
            raise ValueError("rclone_extra_flags 的引号格式无效") from err
        return []

    safe: List[str] = []
    index = 0
    while index < len(tokens):
        name, equals, value = tokens[index].partition("=")
        name = name.lower()
        index += 1
        if name in _RCLONE_BOOL_FLAGS:
            if not equals and index < len(tokens) and tokens[index].lower() in _RCLONE_BOOL_VALUES:
                equals, value = "=", tokens[index]
                index += 1
            if name not in blocked and (not equals or value.lower() in _RCLONE_BOOL_VALUES):
                safe.append(f"{name}={value.lower()}" if equals else name)
                continue
        elif (pattern := _RCLONE_VALUE_PATTERNS.get(name)) is not None:
            if not equals and index < len(tokens) and not tokens[index].startswith("-"):
                value = tokens[index]
                index += 1
            if name not in blocked and pattern.fullmatch(value):
                safe.extend([f"{name}={value}"] if equals else [name, value])
                continue
        if strict:
            raise ValueError("rclone_extra_flags 含不受支持的调优选项或参数值")
    return safe


async def list_rclone_remotes(
    settings: RuntimeSettings,
    cancel_event: Optional[asyncio.Event] = None,
) -> List[Dict[str, str]]:
    """List configured rclone remotes with their backend types."""
    rclone = (settings.rclone_bin or "rclone").strip()
    timeout = min(settings.rclone_timeout_seconds, 30)
    rc, out, _ = await _run_cmd(
        [rclone, "listremotes", "--long"],
        timeout=timeout,
        cancel_event=cancel_event,
    )
    if rc == 0 and out.strip():
        mapping = _parse_listremotes_long(out)
        return [{"name": name, "type": rtype} for name, rtype in mapping.items()]
    rc2, out2, _ = await _run_cmd(
        [rclone, "listremotes"],
        timeout=timeout,
        cancel_event=cancel_event,
    )
    if rc2 == 0 and out2.strip():
        return [
            {"name": line.strip().rstrip(":"), "type": ""}
            for line in out2.splitlines()
            if line.strip().rstrip(":")
        ]
    return []


async def detect_remote_type(
    settings: RuntimeSettings,
    cancel_event: Optional[asyncio.Event] = None,
) -> Optional[str]:
    rclone = (settings.rclone_bin or "rclone").strip()
    remote = (settings.rclone_remote or "").strip().rstrip(":")
    if not remote:
        return None
    rc, out, _ = await _run_cmd(
        [rclone, "listremotes", "--long"],
        timeout=min(settings.rclone_timeout_seconds, 60),
        cancel_event=cancel_event,
    )
    if rc == 0 and out.strip():
        remotes = _parse_listremotes_long(out)
        if remote in remotes and remotes[remote]:
            return remotes[remote]
    return "pikpak" if remote.lower() == "pikpak" else None


def build_remote_dir(settings: RuntimeSettings, uploader_folder: str, site: str = "pornhub") -> str:
    remote = (settings.rclone_remote or "pikpak").strip().rstrip(":")
    if not _valid_remote_name(remote):
        raise ValueError("rclone 远端名称无效，请使用 rclone.conf 中的名称")
    norm_site = (site or "pornhub").strip().lower()
    if norm_site in {"xhamster", "xh"}:
        base = (getattr(settings, "rclone_xh_remote_base_dir", "xHamster") or "xHamster").strip().strip("/")
    else:
        base = (settings.rclone_remote_base_dir or "Pornhub").strip().strip("/")
    sub = (uploader_folder or "Ungrouped").strip().strip("/")
    if not _valid_remote_path(base) or not _valid_remote_path(sub):
        raise ValueError("rclone 目标目录含不受支持的路径成分")
    return f"{remote}:{base}/{sub}" if base else f"{remote}:{sub}"


def _valid_remote_name(remote: str) -> bool:
    return bool(re.fullmatch(r"[\w.][\w. -]*", remote)) and remote not in {".", ".."}


def _valid_remote_path(path: str) -> bool:
    return not re.search(r"[\\:\x00-\x1f\x7f]", path) and all(part not in {".", ".."} for part in path.split("/"))


def build_rclone_copy_opts(
    settings: RuntimeSettings,
    *,
    remote_type: Optional[str] = None,
    stream_stats: bool = False,
    force: bool = False,
) -> List[str]:
    raw_level = str(settings.rclone_log_level or "ERROR").strip().upper()
    # Rclone reports completed transfers at INFO, including when progress is disabled.
    effective_log_level = raw_level if raw_level in {"DEBUG", "INFO"} else "INFO"
    opts = [
        "--no-traverse",
        f"--transfers={settings.rclone_transfers}",
        f"--checkers={settings.rclone_checkers}",
    ]
    if force:
        opts.append("--ignore-times")
    elif settings.rclone_ignore_size:
        opts.append("--ignore-size")
    else:
        # Skip re-uploading files already present on the remote with matching exact size
        # (common during compensation retries after a cancelled run), while still
        # overwriting partial or different-quality files whose byte size differs.
        opts.append("--size-only")
    effective_type = (
        remote_type.strip().lower()
        if isinstance(remote_type, str) and remote_type.strip()
        else ("pikpak" if (settings.rclone_remote or "").strip().rstrip(":").lower() == "pikpak" else "")
    )
    if _should_ignore_rclone_checksum(settings, effective_type):
        opts.append("--ignore-checksum")
    if effective_type == "pikpak":
        opts.extend(
            [
                f"--pikpak-upload-concurrency={settings.rclone_pikpak_upload_concurrency}",
                f"--pikpak-chunk-size={settings.rclone_pikpak_chunk_size}",
            ]
        )
    elif effective_type == "drive":
        drive_chunk = str(getattr(settings, "rclone_drive_chunk_size", "64Mi") or "").strip()
        if drive_chunk:
            opts.append(f"--drive-chunk-size={drive_chunk}")
        if getattr(settings, "rclone_drive_stop_on_upload_limit", True):
            opts.append("--drive-stop-on-upload-limit")

    if settings.rclone_tpslimit > 0:
        opts.append(f"--tpslimit={settings.rclone_tpslimit}")
        if settings.rclone_tpslimit_burst > 0:
            opts.append(f"--tpslimit-burst={settings.rclone_tpslimit_burst}")

    blocked = frozenset({"--log-level", "--use-json-log", "--log-format", "--stats", "--stats-log-level"})
    if force:
        blocked |= {
            "--size-only", "--ignore-size", "--ignore-existing", "--ignore-times",
            "--update", "--compare-dest", "--copy-dest",
        }
    extra_flags = parse_safe_rclone_extra_flags(getattr(settings, "rclone_extra_flags", ""), blocked=blocked)
    flag_names = {flag.split("=", 1)[0].lower() for flag in extra_flags if flag.startswith("--")}
    if "--buffer-size" not in flag_names:
        opts.append("--buffer-size=8Mi")
    if "--use-mmap" not in flag_names:
        opts.append("--use-mmap")
    if "--contimeout" not in flag_names:
        opts.append("--contimeout=20s")
    if "--timeout" not in flag_names:
        opts.append("--timeout=45s")
    opts.extend(extra_flags)
    opts.extend([f"--log-level={effective_log_level}", "--use-json-log"])
    opts.extend(["--stats=300ms", "--stats-log-level=NOTICE"] if stream_stats else ["--stats=0"])
    return opts


# Per-file upload buffering defaults for the rclone version pinned in the image.
_CHUNK_SIZE_DEFAULTS = {
    "pikpak": "5Mi", "drive": "8Mi", "s3": "5Mi", "onedrive": "10Mi",
    "dropbox": "48Mi", "sftp": "32Ki",
}
_CHUNK_CONCURRENCY_DEFAULTS = {"pikpak": 4, "s3": 4, "sftp": 64}
_REMOTE_BUFFER_KEYS = frozenset({"chunk_size", "upload_concurrency", "concurrency", "max_upload_parts"})


async def _read_remote_buffer_options(
    rclone: str, remote: str, stop: Optional[asyncio.Event],
) -> Dict[str, str]:
    rc, output, _ = await _run_cmd([rclone, "config", "redacted", remote], timeout=15, cancel_event=stop)
    if rc:
        return {}
    options = {}
    for line in output.splitlines():
        key, sep, value = line.partition("=")
        key = key.strip()
        if sep and key in _REMOTE_BUFFER_KEYS:
            options[key] = value.strip()
    return options


def _rclone_size_bytes(value: str, default: int) -> int:
    if value.lower() == "off":
        return 0
    match = re.fullmatch(r"([0-9]+(?:\.[0-9]+)?)([kmgtpe](?:i?b|i)?|b)?", value, re.I)
    if match is None:
        return default
    number, suffix = match.groups()
    # A bare rclone size is in KiB.
    power = "bkmgtpe".index((suffix or "k")[0].lower())
    return min(2**63 - 1, int(float(number) * (1024**power))) if len(number) <= 20 else default


def _copy_budget_request(
    cmd: List[str],
    remote_type: Optional[str],
    remote_options: Dict[str, str],
    file_count: int,
    largest_file: int,
    budget_bytes: int = _UPLOAD_BUFFER_BUDGET,
) -> Tuple[int, int]:
    flags = {}
    for index, token in enumerate(cmd[4:], start=4):
        name, sep, value = token.partition("=")
        if name in _RCLONE_VALUE_PATTERNS:
            flags[name] = value if sep else cmd[index + 1]

    def positive_int(value: str, default: int) -> int:
        try:
            return max(1, int(value))
        except ValueError:
            return default

    transfers = min(file_count, positive_int(flags.get("--transfers", "1"), 1))
    buffer_bytes = _rclone_size_bytes(flags.get("--buffer-size", "8Mi"), 8 * 1024 * 1024)
    backend = (remote_type or "").lower()
    if backend not in _CHUNK_SIZE_DEFAULTS:
        # A wrapped or unknown backend can hide its multipart options. Serialize its copies.
        return transfers, buffer_bytes if backend == "webdav" else max(budget_bytes, _UPLOAD_BUFFER_BUDGET)

    remote = cmd[3].split(":", 1)[0].upper().replace("-", "_").replace(" ", "_")

    def option(name: str, default: str) -> str:
        env_name = name.upper()
        return (
            flags.get(f"--{backend}-{name.replace('_', '-')}")
            or os.environ.get(f"RCLONE_CONFIG_{remote}_{env_name}")
            or os.environ.get(f"RCLONE_{backend.upper()}_{env_name}")
            or os.environ.get(f"RCLONE_{env_name}")
            or remote_options.get(name)
            or default
        )

    default_size = _CHUNK_SIZE_DEFAULTS[backend]
    chunk_bytes = _rclone_size_bytes(option("chunk_size", default_size), _rclone_size_bytes(default_size, 0))
    concurrency = _CHUNK_CONCURRENCY_DEFAULTS.get(backend, 1)
    if backend in _CHUNK_CONCURRENCY_DEFAULTS:
        name = "concurrency" if backend == "sftp" else "upload_concurrency"
        concurrency = positive_int(option(name, str(concurrency)), concurrency)
    if backend in {"s3", "pikpak"}:
        part_limit = positive_int(option("max_upload_parts", "10000"), 10000) if backend == "s3" else 10000
        # rclone rounds an automatically increased part size to the next MiB.
        mib = 1024 * 1024
        chunk_bytes = max(chunk_bytes, ((largest_file + part_limit * mib - 1) // (part_limit * mib)) * mib)
    if backend == "s3":
        streams = flags.get("--multi-thread-streams", os.environ.get("RCLONE_MULTI_THREAD_STREAMS", "1"))
        concurrency = max(concurrency, positive_int(streams, 1))
    return transfers, max(buffer_bytes, chunk_bytes * concurrency)


@dataclass(frozen=True)
class _RemoteVerification:
    ok: bool
    reason: str = ""
    size_only: bool = False
    hash_mismatch: bool = False


_RCLONE_INLINE_HASH_BACKENDS = frozenset({"drive", "onedrive", "dropbox"})
_PREHASH_BACKEND_ALGORITHMS: Dict[str, str] = {
    "drive": "md5",
    "onedrive": "sha1",
}
_TRUTHY_ENV_VALUES = frozenset({"1", "true", "yes", "on", "t"})


def _should_ignore_rclone_checksum(settings: RuntimeSettings, effective_type: str) -> bool:
    """Decide whether to pass `--ignore-checksum` to `rclone copy`/`copyto`.

    - ``"ignore"``: always pass ``--ignore-checksum`` (external `lsjson` verifies instead).
    - ``"always"``: never pass ``--ignore-checksum`` (always let rclone check post-copy hash).
    - ``"auto"`` (default): omit ``--ignore-checksum`` on backends with reliable native
      upload-response hashes (Google Drive / OneDrive / Dropbox) so rclone verifies
      streamed hashes inline with zero extra disk read; pass ``--ignore-checksum`` on
      PikPak / S3 / WebDAV / wrapped / unknown backends where native hashes are missing
      or inconsistent, and verify via external `lsjson` instead.
    """
    mode = str(getattr(settings, "rclone_checksum_mode", "auto") or "auto").strip().lower()
    if mode == "ignore":
        return True
    if mode == "always":
        return False
    return (effective_type or "").strip().lower() not in _RCLONE_INLINE_HASH_BACKENDS


def _opt_enables_flag(opts: List[str], flag_name: str) -> bool:
    enabled = False
    target = flag_name.lower()
    for token in opts:
        name, sep, value = token.partition("=")
        if name.lower() != target:
            continue
        enabled = True if not sep else value.strip().lower() in _TRUTHY_ENV_VALUES
    return enabled


def _can_trust_rclone_inline_verify(
    remote_type: Optional[str],
    settings: RuntimeSettings,
    copy_opts: List[str],
) -> bool:
    """Return True when rclone itself enforces post-copy checksum & size verification.

    Applies only to backends whose upload protocol returns a strong hash that rclone
    validates against its streamed local hash during `rclone copy`/`copyto`, and only
    when checksum/size checks are not disabled by settings, extra flags, or env vars.
    """
    backend = (remote_type or "").strip().lower()
    if backend not in _RCLONE_INLINE_HASH_BACKENDS:
        return False
    if _should_ignore_rclone_checksum(settings, backend):
        return False
    if getattr(settings, "rclone_ignore_size", False):
        return False
    if getattr(settings, "rclone_verify_download", False):
        return False
    if _opt_enables_flag(copy_opts, "--ignore-checksum") or _opt_enables_flag(copy_opts, "--ignore-size"):
        return False
    if os.environ.get("RCLONE_IGNORE_CHECKSUM", "").strip().lower() in _TRUTHY_ENV_VALUES:
        return False
    if os.environ.get("RCLONE_IGNORE_SIZE", "").strip().lower() in _TRUTHY_ENV_VALUES:
        return False
    return True


class _AnyStopEvent:
    """Lightweight composite stop checker for `_hash_file`."""

    __slots__ = ("_events",)

    def __init__(self, *events: Optional[asyncio.Event]) -> None:
        self._events = tuple(ev for ev in events if ev is not None)

    def is_set(self) -> bool:
        return any(ev.is_set() for ev in self._events)


def _hash_file(path: Path, algorithm: str, stop: Optional[asyncio.Event]) -> str:
    digest = hashlib.new(algorithm)
    with path.open("rb") as source:
        while True:
            if stop is not None and stop.is_set():
                raise StopRequested
            chunk = source.read(1024 * 1024)
            if not chunk:
                return digest.hexdigest()
            digest.update(chunk)


async def _verify_remote_file_detailed(
    rclone: str,
    remote_dir: str,
    download_dir: Path,
    local_path: Path,
    relative: str,
    snapshot: FileSnapshot,
    settings: RuntimeSettings,
    *,
    remote_relative: Optional[str] = None,
    cancel_event: Optional[asyncio.Event] = None,
    prehash: Optional[Tuple[str, asyncio.Task[Optional[str]]]] = None,
) -> _RemoteVerification:
    """Verify remote file existence, exact size, and hash (optional download check)."""
    remote_rel = (remote_relative or relative).strip()
    rc, stdout, stderr = await _run_cmd(
        [
            rclone,
            "lsjson",
            "--stat",
            "--no-mimetype",
            "--no-modtime",
            f"{remote_dir}/{remote_rel}",
            "--hash",
            f"--log-level={settings.rclone_log_level}",
        ],
        timeout=min(settings.rclone_timeout_seconds, 60),
        cancel_event=cancel_event,
    )
    if rc != 0 or not stdout.strip():
        err_lines = [line.strip() for line in (stderr or "").splitlines() if line.strip()]
        detail = err_lines[-1] if err_lines else f"lsjson exit={rc}"
        return _RemoteVerification(False, f"远端文件校验失败 ({detail})")
    try:
        meta = json.loads(stdout)
    except json.JSONDecodeError:
        return _RemoteVerification(False, "远端文件元数据解析失败")
    if not isinstance(meta, dict) or meta.get("IsDir") is not False:
        return _RemoteVerification(False, "远端目标不是有效文件")

    local_size = snapshot[2]
    remote_size = meta.get("Size")
    if type(remote_size) is not int or remote_size != local_size or local_size < settings.min_file_size_bytes:
        return _RemoteVerification(False, f"远端文件大小不匹配（远端 {remote_size} != 本地 {local_size}）")

    hashes = meta.get("Hashes")
    if isinstance(hashes, dict):
        hashes = {str(name).lower().replace("-", ""): value for name, value in hashes.items()}
        # Prefer MD5 -> SHA1 -> SHA256: integrity checks against upload corruption are
        # equally strong while MD5 runs 2.5x-4x faster on VPS CPUs without SHA-NI.
        supported = (("md5", 32), ("sha1", 40), ("sha256", 64))
        for name, width in supported:
            digest = hashes.get(name)
            if not isinstance(digest, str) or len(digest) != width or not re.fullmatch(r"[0-9a-fA-F]+", digest):
                continue

            try:
                local_digest: Optional[str] = None
                if prehash is not None and prehash[0] == name:
                    with contextlib.suppress(asyncio.CancelledError):
                        local_digest = await prehash[1]
                    if cancel_event is not None and cancel_event.is_set():
                        return _RemoteVerification(False, "已取消校验")
                if local_digest is None:
                    local_digest = await asyncio.to_thread(_hash_file, local_path, name, cancel_event)
                if local_digest == digest.lower():
                    return _RemoteVerification(True)
                return _RemoteVerification(False, f"远端 {name.upper()} 校验和不匹配", hash_mismatch=True)
            except StopRequested:
                return _RemoteVerification(False, "已取消校验")
            except OSError:
                return _RemoteVerification(False, "读取本地文件计算校验和失败")
            except ValueError:
                # The local hashing provider may disable a specific algorithm.
                continue

    # Per rclone docs, some backends (notably PikPak) omit MD5/SHA hashes on uploaded
    # files because they use proprietary piece hashes (e.g. GCID) during upload.
    # Only fall back to `rclone check --download` (which re-downloads the entire file)
    # when explicitly opted in via `rclone_verify_download`.
    if not getattr(settings, "rclone_verify_download", False):
        return _RemoteVerification(True, size_only=True)

    if remote_rel == relative:
        with _upload_file_list([relative]) as check_list:
            rc, matching, stderr_chk = await _run_cmd(
                [rclone, "check", str(download_dir), remote_dir,
                 "--one-way", "--download", "--match", "-", "--files-from-raw", str(check_list),
                 f"--log-level={settings.rclone_log_level}"],
                timeout=settings.rclone_timeout_seconds,
                cancel_event=cancel_event,
            )
        if rc == 0 and relative in matching.splitlines():
            return _RemoteVerification(True)
        err_lines = [line.strip() for line in (stderr_chk or "").splitlines() if line.strip()]
        detail = err_lines[-1] if err_lines else f"check exit={rc}"
        return _RemoteVerification(False, f"远端回下校验未通过 ({detail})")

    remote_digest = hashlib.sha256()
    received = 0

    def hash_chunk(chunk: bytes) -> None:
        nonlocal received
        received += len(chunk)
        if received > local_size:
            raise ValueError("远端回下数据超过预期大小")
        remote_digest.update(chunk)

    try:
        rc, _, stderr = await _run_cmd(
            [rclone, "cat", f"{remote_dir}/{remote_rel}", f"--log-level={settings.rclone_log_level}"],
            timeout=settings.rclone_timeout_seconds, cancel_event=cancel_event, on_stdout_chunk=hash_chunk,
        )
    except ValueError as err:
        return _RemoteVerification(False, str(err))
    if rc != 0:
        err_lines = [line.strip() for line in stderr.splitlines() if line.strip()]
        detail = err_lines[-1] if err_lines else f"cat exit={rc}"
        return _RemoteVerification(False, f"远端回下校验未通过 ({detail})")
    if received != local_size:
        return _RemoteVerification(False, "远端回下大小不一致")
    try:
        if await asyncio.to_thread(_hash_file, local_path, "sha256", cancel_event) == remote_digest.hexdigest():
            return _RemoteVerification(True)
    except StopRequested:
        return _RemoteVerification(False, "已取消校验")
    except OSError:
        return _RemoteVerification(False, "读取文件计算校验和失败")
    return _RemoteVerification(False, "远端回下校验内容不一致")


async def verify_remote_file(
    rclone: str,
    remote_dir: str,
    download_dir: Path,
    local_path: Path,
    relative: str,
    snapshot: FileSnapshot,
    settings: RuntimeSettings,
    *,
    cancel_event: Optional[asyncio.Event] = None,
) -> bool:
    """Require matching remote existence, exact size, and hash when available."""
    verification = await _verify_remote_file_detailed(
        rclone,
        remote_dir,
        download_dir,
        local_path,
        relative,
        snapshot,
        settings,
        cancel_event=cancel_event,
    )
    return verification.ok


@contextlib.contextmanager
def _upload_file_list(files: List[str]):
    path: Optional[Path] = None
    try:
        with tempfile.NamedTemporaryFile(mode="w", encoding="utf-8", newline="\n", delete=False,
                                         prefix="phdl_upload_", suffix=".txt") as stream:
            path = Path(stream.name)
            for relative in files:
                stream.write(relative + "\n")
        yield path
    finally:
        if path is not None:
            with contextlib.suppress(OSError):
                path.unlink(missing_ok=True)


async def _probe_single_remote(
    rclone: str,
    remote: str,
    base: str,
    remotes_map: Dict[str, str],
    timeout: float,
) -> Tuple[bool, str, str]:
    """Check one remote's existence and directory accessibility.

    Returns ``(ok, detail, detected_type)``.
    """
    if not _valid_remote_name(remote) or not _valid_remote_path(base):
        return False, "rclone 远端名称或目标目录无效", ""
    if remote not in remotes_map:
        available = ", ".join(remotes_map.keys()) or "无"
        return False, f"未在 rclone.conf 找到远端 '{remote}'（当前可用: {available}）", ""

    rtype = remotes_map.get(remote) or ""
    target = f"{remote}:{base}" if base else f"{remote}:"
    rc3, _, err3 = await _run_cmd(
        [rclone, "lsd", target, "--max-depth", "1"],
        timeout=timeout,
    )
    if rc3 == 0:
        return True, target, rtype

    err3_text = (err3 or "").strip()
    if base and ("directory not found" in err3_text.lower() or "not found" in err3_text.lower()):
        rc_root, _, err_root = await _run_cmd(
            [rclone, "lsd", f"{remote}:", "--max-depth", "1"],
            timeout=timeout,
        )
        if rc_root == 0:
            return True, f"{remote}:（{base} 目录将在首次上传时自动创建）", rtype
        err3_text = (err_root or err3_text).strip()

    return False, f"远端目录 '{target}' 访问失败: {err3_text or f'exit={rc3}'}", rtype


async def test_rclone_remotes(
    settings: RuntimeSettings,
) -> Tuple[bool, str, List[Dict[str, Any]]]:
    """Test primary remote and any configured backup remotes, returning per-remote statuses."""
    rclone = (settings.rclone_bin or "rclone").strip()
    short_timeout = min(settings.rclone_timeout_seconds, 60)
    rc, out, err = await _run_cmd([rclone, "version"], timeout=short_timeout)
    if rc != 0:
        return False, f"rclone 不可用: {err.strip() or f'exit={rc}'}", []

    chain = settings.rclone_remote_chain()
    if not chain:
        return False, "未配置 rclone remote 名称", []

    rc2, out2, err2 = await _run_cmd([rclone, "listremotes", "--long"], timeout=short_timeout)
    remotes_map: Dict[str, str] = {}
    if rc2 == 0:
        remotes_map = _parse_listremotes_long(out2)
    else:
        rc2_fb, out2_fb, err2_fb = await _run_cmd([rclone, "listremotes"], timeout=short_timeout)
        if rc2_fb != 0:
            return False, f"读取 rclone remotes 失败: {(err2_fb or err2).strip()}", []
        remotes_map = {line.strip().rstrip(":"): "" for line in out2_fb.splitlines() if line.strip()}

    base = (settings.rclone_remote_base_dir or "").strip().strip("/")
    ver_line = out.splitlines()[0].strip() if out.strip() else "rclone ok"

    probes = await asyncio.gather(
        *[_probe_single_remote(rclone, r, base, remotes_map, short_timeout) for r in chain]
    )
    results: List[Dict[str, Any]] = []
    for remote_name, (ok_i, detail_i, rtype_i) in zip(chain, probes):
        results.append(
            {
                "remote": remote_name,
                "type": rtype_i,
                "ok": ok_i,
                "message": detail_i,
            }
        )

    if len(chain) == 1:
        r0 = results[0]
        if not r0["ok"]:
            return False, str(r0["message"]), results
        type_tag = f", type={r0['type']}" if r0["type"] else ""
        return True, f"连接成功 ({ver_line}{type_tag} -> {r0['message']})", results

    ok_items = [r for r in results if r["ok"]]
    fail_items = [r for r in results if not r["ok"]]
    if not fail_items:
        labels = [
            f"{r['remote']}({r['type']})" if r["type"] else r["remote"]
            for r in ok_items
        ]
        return True, f"连接成功 ({ver_line}) · 全部 {len(chain)} 个远端可用: {' → '.join(labels)}", results

    fail_desc = "；".join(f"{r['remote']}: {r['message']}" for r in fail_items)
    return (
        False,
        f"部分远端连接失败（可用 {len(ok_items)}/{len(chain)}）：{fail_desc}",
        results,
    )


async def test_rclone_connection(settings: RuntimeSettings) -> Tuple[bool, str]:
    ok, msg, _ = await test_rclone_remotes(settings)
    return ok, msg


async def _gather_upload_tasks(*operations: Coroutine[Any, Any, _T]) -> list[_T]:
    tasks = [asyncio.create_task(operation) for operation in operations]
    try:
        return await asyncio.gather(*tasks)
    except BaseException:
        for task in tasks:
            if not task.done() and not task.cancelling():
                task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        raise


async def upload_file_batch(
    download_dir: Path,
    uploader_folder: str,
    files_by_viewkey: Dict[str, Path],
    settings: RuntimeSettings,
    cancel_event: Optional[asyncio.Event] = None,
    *,
    session_cache: Optional[UploadSessionCache] = None,
    on_progress: Optional[UploadProgressCallback] = None,
    on_file_verified: Optional[UploadVerifiedCallback] = None,
    remote_names_by_viewkey: Optional[Dict[str, str]] = None,
    site: str = "pornhub",
) -> UploadBatchResult:
    """Copy and verify the batch. The caller records success before deleting any source."""
    remote_dir = build_remote_dir(settings, uploader_folder, site=site)
    result = UploadBatchResult(remote_dir=remote_dir)
    if not files_by_viewkey:
        return result

    root = download_dir.resolve()
    entries: Dict[str, Tuple[Path, str, str, FileSnapshot]] = {}
    for vk, path in files_by_viewkey.items():
        try:
            relative = path.resolve(strict=True).relative_to(root).as_posix()
        except (OSError, ValueError):
            result.failed_viewkeys.append(vk)
            continue
        snapshot = file_snapshot(path)
        if (
            snapshot is None or "\n" in relative or "\r" in relative
            or not await asyncio.to_thread(is_valid_video_file, path, settings.min_file_size_bytes, snapshot[2])
        ):
            result.failed_viewkeys.append(vk)
            continue
        custom_name = str((remote_names_by_viewkey or {}).get(vk) or "").strip()
        if custom_name and "/" not in custom_name and "\\" not in custom_name and "\n" not in custom_name and "\r" not in custom_name:
            parent_rel = Path(relative).parent.as_posix()
            remote_rel = f"{parent_rel}/{custom_name}" if parent_rel not in {"", "."} else custom_name
        else:
            remote_rel = relative
        entries[vk] = (path, relative, remote_rel, snapshot)
    if not entries:
        result.error = "没有可上传且完整的本地文件"
        return result

    rclone = (settings.rclone_bin or "rclone").strip()
    remote_name = remote_dir.split(":", 1)[0]
    remote_key = remote_name.lower()
    budget = session_cache.budget if session_cache is not None else None
    remote_options: Dict[str, str] = {}
    # Initializers belong to the upload session. Stopping one waiter must leave
    # other workers waiting on the same remote or directory unaffected.
    cache = session_cache or UploadSessionCache(cancel_event=cancel_event)

    async def detect() -> Optional[str]:
        kind = await detect_remote_type(settings, cancel_event=cache.cancel_event)
        if cache.cancel_event is None or not cache.cancel_event.is_set():
            cache.remote_types[remote_key] = kind
            cache.remote_type = kind
            cache.remote_type_checked = True
        return kind

    async def read_options() -> Dict[str, str]:
        options = await _read_remote_buffer_options(rclone, remote_name, cache.cancel_event)
        if cache.cancel_event is None or not cache.cancel_event.is_set():
            cache.remote_buffer_options[remote_key] = options
        return options

    async def mkdir() -> Tuple[int, str, str]:
        outcome = await _run_cmd(
            [rclone, "mkdir", remote_dir, f"--log-level={settings.rclone_log_level}"],
            timeout=min(settings.rclone_timeout_seconds, 60),
            cancel_event=cache.cancel_event,
        )
        if outcome[0] == 0:
            cache.created_remote_dirs.add(remote_dir)
        return outcome

    try:
        if session_cache is None:
            remote_type = await detect()
        elif remote_key in cache.remote_types:
            remote_type = cache.remote_types[remote_key]
        else:
            remote_type = await cache.initialize(
                cache.remote_type_tasks,
                remote_key,
                detect,
                cancel_event,
                cached=lambda: (remote_key in cache.remote_types, cache.remote_types.get(remote_key)),
            )
        if budget is not None and remote_type in _CHUNK_SIZE_DEFAULTS and remote_type != "pikpak":
            if remote_key in cache.remote_buffer_options:
                remote_options = cache.remote_buffer_options[remote_key]
            else:
                remote_options = await cache.initialize(
                    cache.buffer_option_tasks,
                    remote_key,
                    read_options,
                    cancel_event,
                    cached=lambda: (
                        remote_key in cache.remote_buffer_options,
                        cache.remote_buffer_options.get(remote_key, {}),
                    ),
                )
        if remote_dir not in cache.created_remote_dirs:
            if session_cache is None:
                rc_mk, _, err_mk = await mkdir()
            else:
                rc_mk, _, err_mk = await cache.initialize(
                    cache.mkdir_tasks,
                    remote_dir,
                    mkdir,
                    cancel_event,
                    cached=lambda: (remote_dir in cache.created_remote_dirs, (0, "", "")),
                )
            if rc_mk != 0:
                result.failed_viewkeys.extend(entries)
                err_msg, fatal_msg = summarize_rclone_error(
                    err_mk.splitlines(), rc=rc_mk, remote_type=remote_type, action="mkdir",
                )
                result.error = err_msg or f"rclone mkdir 失败 (code={rc_mk})"
                result.fatal_limit_error = fatal_msg
                return result
    except StopRequested:
        result.failed_viewkeys.extend(entries)
        result.error = "rclone 执行已取消"
        return result

    def _make_stderr_handler(
        subset: Dict[str, Tuple[Path, str, str, FileSnapshot]],
        error_sink: deque[str],
        transferred: Set[str],
    ) -> Callable[[str], None]:
        by_relative: Dict[str, Tuple[str, int]] = {}
        by_name: Dict[str, Tuple[str, int]] = {}
        for vk_item, (_, loc_rel, rem_rel, snap) in subset.items():
            by_relative[loc_rel] = (vk_item, snap[2])
            by_relative[rem_rel] = (vk_item, snap[2])
            by_name[Path(loc_rel).name] = (vk_item, snap[2])
            by_name[Path(rem_rel).name] = (vk_item, snap[2])
        sole_entry: Optional[Tuple[str, int]] = (
            next(((vk_item, snap[2]) for vk_item, (_, _, _, snap) in subset.items()), None)
            if len(subset) == 1
            else None
        )
        copy_started = time.monotonic()
        active_progress: Dict[str, Tuple[int, int]] = {}
        speed_windows: Dict[str, deque[Tuple[float, int]]] = {}
        last_speeds: Dict[str, float] = {}

        def _smoothed_upload_speed(
            vk_key: str,
            sent_bytes: int,
            raw_speed: Any,
            avg_speed: Any,
            per_item_fallback: float,
        ) -> float:
            if sent_bytes <= 0:
                last_speeds[vk_key] = 0.0
                return 0.0
            reported = _positive_float(avg_speed) or _positive_float(raw_speed) or max(0.0, per_item_fallback)
            now = time.monotonic()
            win = speed_windows.get(vk_key)
            if win is None:
                start_ts = copy_started if sole_entry is not None else now
                win = deque([(start_ts, 0)])
                speed_windows[vk_key] = win
            if sent_bytes >= win[-1][1]:
                if len(win) > 1 and (now - win[-1][0]) < 0.15:
                    win[-1] = (now, sent_bytes)
                else:
                    win.append((now, sent_bytes))
            cutoff = now - _UPLOAD_SPEED_WINDOW_SECONDS
            while len(win) > 2 and win[1][0] <= cutoff:
                win.popleft()
            oldest_ts, oldest_bytes = win[0]
            delta_bytes = max(0, sent_bytes - oldest_bytes)
            span = max(_UPLOAD_SPEED_MIN_SPAN_SECONDS, now - oldest_ts)
            window_speed = delta_bytes / span
            candidate = min(reported, window_speed) if reported > 0 else window_speed
            prev = last_speeds.get(vk_key)
            if prev is not None and prev > 0:
                alpha = 0.35 if candidate > prev else 0.6
                candidate = alpha * candidate + (1.0 - alpha) * prev
            last_speeds[vk_key] = candidate
            return candidate

        def _on_stderr_line(line: str) -> None:
            parsed = parse_rclone_json_line(line)
            if parsed is None:
                text = (line or "").strip()
                if text:
                    error_sink.append(text[:4096])
                return
            lvl = str(parsed.get("level") or "").lower()
            message = str(parsed.get("msg") or "").strip()
            if lvl == "info" and message.lower().startswith(("copied (", "multi-thread copied (")):
                name = str(parsed.get("object") or "")
                matched = by_relative.get(name) or by_relative.get(name.replace("\\", "/"))
                if matched is None and sole_entry is not None:
                    matched = by_name.get(name) or by_name.get(Path(name).name)
                if matched is not None and parsed.get("size", matched[1]) == matched[1]:
                    transferred.add(matched[0])
                    if on_progress is not None and matched[0] in active_progress:
                        _, done_total = active_progress.pop(matched[0])
                        speed_windows.pop(matched[0], None)
                        last_speeds.pop(matched[0], None)
                        on_progress(matched[0], done_total, done_total, 0.0, "uploading")
            if lvl in {"error", "critical", "fatal", "warning"}:
                err_field = str(parsed.get("error") or "").strip()
                if message:
                    error_sink.append(message[:4096])
                if err_field and err_field not in message:
                    error_sink.append(err_field[:4096])
            if on_progress is None:
                return
            stats = parsed.get("stats")
            if not isinstance(stats, dict):
                return
            transferring = stats.get("transferring")
            if isinstance(transferring, list) and transferring:
                fallback_speed = _positive_float(stats.get("speed"))
                per_item_fallback = fallback_speed / max(1, len(transferring))
                seen_vks: Set[str] = set()
                for item in transferring:
                    if not isinstance(item, dict):
                        continue
                    name = str(item.get("name") or "").strip()
                    matched = by_relative.get(name) or by_name.get(Path(name).name) or sole_entry
                    if matched is None:
                        continue
                    vk_m, local_total = matched
                    if vk_m in transferred:
                        continue
                    seen_vks.add(vk_m)
                    raw_total = item.get("size")
                    total = int(raw_total) if isinstance(raw_total, (int, float)) and raw_total > 0 else local_total
                    raw_bytes = item.get("bytes")
                    sent = int(raw_bytes) if isinstance(raw_bytes, (int, float)) and raw_bytes >= 0 else 0
                    if total > 0:
                        sent = min(sent, total)
                    speed = _smoothed_upload_speed(
                        vk_m, sent, item.get("speed"), item.get("speedAvg"), per_item_fallback,
                    )
                    active_progress[vk_m] = (sent, total)
                    on_progress(vk_m, sent, total, speed, "uploading")
                for finished_vk in list(active_progress):
                    if finished_vk not in seen_vks:
                        _, done_total = active_progress.pop(finished_vk)
                        speed_windows.pop(finished_vk, None)
                        last_speeds.pop(finished_vk, None)
                        on_progress(finished_vk, done_total, done_total, 0.0, "uploading")
            elif sole_entry is not None:
                vk_m, local_total = sole_entry
                if vk_m in transferred:
                    return
                raw_bytes = stats.get("bytes")
                if isinstance(raw_bytes, (int, float)) and raw_bytes > 0:
                    sent = min(int(raw_bytes), local_total) if local_total > 0 else int(raw_bytes)
                    speed = _smoothed_upload_speed(
                        vk_m, sent, stats.get("speed"), None, 0.0,
                    )
                    active_progress[vk_m] = (sent, local_total)
                    on_progress(vk_m, sent, local_total, speed, "uploading")
            elif active_progress:
                for finished_vk in list(active_progress):
                    _, done_total = active_progress.pop(finished_vk)
                    speed_windows.pop(finished_vk, None)
                    last_speeds.pop(finished_vk, None)
                    on_progress(finished_vk, done_total, done_total, 0.0, "uploading")

        def _flush_remaining() -> None:
            if on_progress is None or (cancel_event is not None and cancel_event.is_set()):
                active_progress.clear()
                speed_windows.clear()
                last_speeds.clear()
                return
            for rem_vk in list(active_progress):
                last_sent, last_total = active_progress.pop(rem_vk)
                speed_windows.pop(rem_vk, None)
                last_speeds.pop(rem_vk, None)
                sent_val = last_total if rem_vk in transferred else last_sent
                on_progress(rem_vk, sent_val, last_total, 0.0, "uploading")

        return _on_stderr_line, _flush_remaining

    same_name_entries = {vk: val for vk, val in entries.items() if val[1] == val[2]}
    renamed_entries = {vk: val for vk, val in entries.items() if val[1] != val[2]}
    verification_entries: Dict[str, Tuple[Path, str, str, FileSnapshot]] = {}
    confirmed_transfers: Set[str] = set()
    inline_verified: Set[str] = set()
    partial_batch = False
    copy_opts = build_rclone_copy_opts(settings, remote_type=remote_type, stream_stats=on_progress is not None)
    inline_trust_eligible = _can_trust_rclone_inline_verify(remote_type, settings, copy_opts)
    verify_sem = asyncio.Semaphore(min(4, max(1, len(entries))))
    prehash_algo = _PREHASH_BACKEND_ALGORITHMS.get((remote_type or "").strip().lower())
    hash_concurrency = 2 if (os.cpu_count() or 2) >= 4 else 1
    if session_cache is not None:
        if session_cache.hash_sem is None:
            session_cache.hash_sem = asyncio.Semaphore(hash_concurrency)
        hash_sem = session_cache.hash_sem
    else:
        hash_sem = asyncio.Semaphore(hash_concurrency)
    prehash_tasks: Dict[str, Tuple[str, asyncio.Task[Optional[str]], asyncio.Event]] = {}

    def _ensure_prehash(vk: str, entry: Tuple[Path, str, str, FileSnapshot]) -> Optional[Tuple[str, asyncio.Task[Optional[str]]]]:
        if not prehash_algo:
            return None
        existing = prehash_tasks.get(vk)
        if existing is not None:
            return existing[0], existing[1]
        local_path, _, _, snap = entry
        stop_ev = asyncio.Event()
        combined_stop = _AnyStopEvent(cancel_event, stop_ev)

        async def _compute() -> Optional[str]:
            acquired = False
            try:
                if combined_stop.is_set():
                    return None
                acquire_task = asyncio.create_task(hash_sem.acquire())
                stop_waiters = [asyncio.create_task(stop_ev.wait())]
                if cancel_event is not None:
                    stop_waiters.append(asyncio.create_task(cancel_event.wait()))
                try:
                    await asyncio.wait({acquire_task, *stop_waiters}, return_when=asyncio.FIRST_COMPLETED)
                finally:
                    for waiter in stop_waiters:
                        if not waiter.done():
                            waiter.cancel()
                    await asyncio.gather(*stop_waiters, return_exceptions=True)
                if acquire_task.done() and not acquire_task.cancelled() and acquire_task.exception() is None:
                    acquired = True
                else:
                    acquire_task.cancel()
                    with contextlib.suppress(asyncio.CancelledError):
                        acquired = bool(await acquire_task)
                if not acquired or combined_stop.is_set() or file_snapshot(local_path) != snap:
                    return None
                digest = await asyncio.to_thread(_hash_file, local_path, prehash_algo, combined_stop)  # type: ignore[arg-type]
                if combined_stop.is_set() or file_snapshot(local_path) != snap:
                    return None
                return digest
            except (StopRequested, OSError, ValueError, asyncio.CancelledError):
                return None
            finally:
                if acquired:
                    hash_sem.release()

        task = asyncio.create_task(_compute())
        prehash_tasks[vk] = (prehash_algo, task, stop_ev)
        return prehash_algo, task

    async def _stop_prehashes(keys: Optional[List[str]] = None) -> None:
        target_keys = list(prehash_tasks) if keys is None else [k for k in keys if k in prehash_tasks]
        tasks_to_wait: List[asyncio.Task[Optional[str]]] = []
        for k in target_keys:
            _, task, stop_ev = prehash_tasks.pop(k)
            stop_ev.set()
            if not task.done():
                tasks_to_wait.append(task)
        if tasks_to_wait:
            await asyncio.gather(*tasks_to_wait, return_exceptions=True)

    async def _run_copy(
        cmd: List[str],
        subset: Dict[str, Tuple[Path, str, str, FileSnapshot]],
        *,
        prehash_during_copy: bool = True,
    ) -> Tuple[int, str, str, Set[str]]:
        errors: deque[str] = deque(maxlen=32)
        transferred: Set[str] = set()
        handler, flush_remaining = _make_stderr_handler(subset, errors, transferred)
        waited_for_budget = False

        def _notify_budget_wait() -> None:
            nonlocal waited_for_budget
            waited_for_budget = True
            if on_progress is None:
                return
            for vk_q, entry_q in subset.items():
                with contextlib.suppress(Exception):
                    on_progress(vk_q, 0, entry_q[3][2], 0.0, "queued")

        try:
            if budget is None:
                reservation = contextlib.nullcontext(len(subset))
            else:
                requested, weight = _copy_budget_request(
                    cmd,
                    remote_type,
                    remote_options,
                    len(subset),
                    max(entry[3][2] for entry in subset.values()),
                    budget_bytes=budget.max_bytes,
                )
                reservation = budget.reserve(requested, weight, cancel_event, on_wait=_notify_budget_wait)
            async with reservation as granted:
                if waited_for_budget and on_progress is not None:
                    for vk_q, entry_q in subset.items():
                        with contextlib.suppress(Exception):
                            on_progress(vk_q, 0, entry_q[3][2], 0.0, "uploading")
                if prehash_during_copy and prehash_algo and not inline_trust_eligible:
                    for vk_p, entry_p in subset.items():
                        _ensure_prehash(vk_p, entry_p)
                if budget is not None:
                    cmd = [*cmd, f"--transfers={granted}"]
                rc, _, stderr = await _run_cmd(
                    cmd, timeout=settings.rclone_timeout_seconds, cancel_event=cancel_event, on_stderr_line=handler,
                )
        except StopRequested:
            flush_remaining()
            return 130, "rclone 执行已取消", "", set()
        for line in stderr.splitlines():
            if parse_rclone_json_line(line) is not None:
                handler(line)
        flush_remaining()
        if rc == 0:
            return rc, "", "", transferred
        error, fatal = summarize_rclone_error(
            [*errors, *stderr.splitlines()], rc=rc, remote_type=remote_type, action=cmd[1],
        )
        return rc, error, fatal, transferred

    async def _copyto(
        vk: str, entry: Tuple[Path, str, str, FileSnapshot], *, force: bool = False,
    ) -> Tuple[int, str, str, Set[str]]:
        if cancel_event is not None and cancel_event.is_set():
            return 130, "rclone 执行已取消", "", set()
        local_path, _, remote_rel, _ = entry
        opts = build_rclone_copy_opts(
            settings, remote_type=remote_type, stream_stats=on_progress is not None, force=True,
        ) if force else copy_opts
        return await _run_copy(
            [rclone, "copyto", str(local_path), f"{remote_dir}/{remote_rel}", *opts],
            {vk: entry},
            prehash_during_copy=not force,
        )

    async def _verify_entry(
        vk: str,
        entry: Tuple[Path, str, str, FileSnapshot],
        *,
        transferred_ok: bool,
        inline_ok: bool,
        partial_same_name: bool = False,
    ) -> Tuple[bool, str, str, str]:
        path, relative, remote_rel, snapshot = entry
        if cancel_event and cancel_event.is_set():
            return False, "", "", ""
        if file_snapshot(path) != snapshot:
            return False, "", "本地文件在上传期间发生变化，已保留本地文件", ""

        # Fast path: rclone copy exited 0 with --ignore-checksum OFF on a backend that
        # validates streamed checksums against the remote upload response, and logged
        # Copied (...) with matching exact byte size.
        if inline_ok:
            if file_snapshot(path) == snapshot and not (cancel_event and cancel_event.is_set()):
                return True, f"{remote_dir}/{remote_rel}", "", ""
            return False, "", "本地文件在上传期间发生变化，已保留本地文件", ""

        if on_progress is not None:
            with contextlib.suppress(Exception):
                on_progress(vk, snapshot[2], snapshot[2], 0.0, "verifying")

        # If we did not prehash during upload (e.g. inline-eligible upload skipped an
        # already-existing remote file), overlap local hashing with `rclone lsjson`.
        prehash_pair = _ensure_prehash(vk, entry)

        async def _verify() -> _RemoteVerification:
            return await _verify_remote_file_detailed(
                rclone, remote_dir, root, path, relative, snapshot, settings,
                remote_relative=remote_rel, cancel_event=cancel_event, prehash=prehash_pair,
            )

        verification = await _verify()
        transferred = transferred_ok
        fatal_err = ""
        unconfirmed_skip = verification.size_only and not transferred and not partial_same_name
        if (verification.hash_mismatch or unconfirmed_skip) and file_snapshot(path) == snapshot:
            rc, error, fatal, recopy_transfers = await _copyto(vk, entry, force=True)
            fatal_err = fatal
            if rc == 0:
                transferred = vk in recopy_transfers
                verification = await _verify()
            else:
                verification = _RemoteVerification(False, error or verification.reason)
        verified = verification.ok and (not verification.size_only or transferred)
        if verified and file_snapshot(path) == snapshot and not (cancel_event and cancel_event.is_set()):
            return True, f"{remote_dir}/{remote_rel}", "", fatal_err
        reason = verification.reason or (
            "远端仅通过大小校验，未确认本次传输" if verification.size_only and not transferred else ""
        )
        return False, "", reason, fatal_err

    async def _verify_and_notify(
        vk: str,
        entry: Tuple[Path, str, str, FileSnapshot],
        *,
        transferred_ok: bool,
        inline_ok: bool,
        partial_same_name: bool = False,
    ) -> Tuple[bool, str, str, str]:
        async with verify_sem:
            ok, remote_path, reason, fatal_err = await _verify_entry(
                vk,
                entry,
                transferred_ok=transferred_ok,
                inline_ok=inline_ok,
                partial_same_name=partial_same_name,
            )
        if ok and on_file_verified is not None and not (cancel_event and cancel_event.is_set()):
            await on_file_verified(vk, entry[3], remote_path, remote_dir)
        return ok, remote_path, reason, fatal_err

    try:
        verify_error = ""
        if same_name_entries:
            with _upload_file_list([entry[1] for entry in same_name_entries.values()]) as list_file:
                cmd = [
                    rclone,
                    "copy",
                    str(root),
                    remote_dir,
                    *copy_opts,
                    "--files-from-raw",
                    str(list_file),
                ]
                rc, error, fatal, transferred = await _run_copy(cmd, same_name_entries)
            if rc != 0:
                result.error = error
                result.fatal_limit_error = fatal
            partial_batch = rc not in {0, 130} and len(same_name_entries) > 1 and not (cancel_event and cancel_event.is_set())
            if rc == 0 or partial_batch:
                verification_entries.update(same_name_entries)
                confirmed_transfers.update(transferred)
                if rc == 0 and inline_trust_eligible:
                    inline_verified.update(transferred)
            else:
                result.failed_viewkeys.extend(same_name_entries)
                await _stop_prehashes(list(same_name_entries))

            verify_items = list(verification_entries.items())
            if len(verify_items) == 1:
                vk0, entry0 = verify_items[0]
                outcomes = [
                    await _verify_and_notify(
                        vk0,
                        entry0,
                        transferred_ok=(vk0 in confirmed_transfers),
                        inline_ok=(vk0 in inline_verified),
                        partial_same_name=partial_batch,
                    )
                ]
            elif len(verify_items) > 1:
                outcomes = await _gather_upload_tasks(
                    *(
                        _verify_and_notify(
                            vk,
                            entry,
                            transferred_ok=(vk in confirmed_transfers),
                            inline_ok=(vk in inline_verified),
                            partial_same_name=partial_batch,
                        )
                        for vk, entry in verify_items
                    )
                )
            else:
                outcomes = []

            for (vk, entry), (ok, remote_path, reason, fatal_err) in zip(verify_items, outcomes, strict=True):
                if fatal_err:
                    result.fatal_limit_error = result.fatal_limit_error or fatal_err
                if ok:
                    result.uploaded_viewkeys.append(vk)
                    result.verified_sources[vk] = entry[3]
                    result.remote_paths[vk] = remote_path
                else:
                    result.failed_viewkeys.append(vk)
                    verify_error = verify_error or reason

        if renamed_entries and (result.fatal_limit_error or (cancel_event and cancel_event.is_set())):
            result.failed_viewkeys.extend(renamed_entries)
            await _stop_prehashes(list(renamed_entries))
        elif renamed_entries:
            transfer_sem = asyncio.Semaphore(max(1, int(settings.rclone_transfers)))

            async def _copy_and_verify_renamed(
                vk: str, entry: Tuple[Path, str, str, FileSnapshot],
            ) -> Tuple[bool, str, str, str]:
                async with transfer_sem:
                    rc, error, fatal, transferred = await _copyto(vk, entry)
                if rc != 0:
                    await _stop_prehashes([vk])
                    return False, "", error, fatal
                ok, remote_path, reason, verify_fatal = await _verify_and_notify(
                    vk,
                    entry,
                    transferred_ok=(vk in transferred),
                    inline_ok=(inline_trust_eligible and vk in transferred),
                )
                await _stop_prehashes([vk])
                return ok, remote_path, reason, (verify_fatal or fatal)

            renamed_items = list(renamed_entries.items())
            if len(renamed_items) == 1:
                renamed_outcomes = [await _copy_and_verify_renamed(*renamed_items[0])]
            else:
                renamed_outcomes = await _gather_upload_tasks(
                    *(_copy_and_verify_renamed(vk, entry) for vk, entry in renamed_items)
                )

            for (vk, entry), (ok, remote_path, reason, fatal_err) in zip(renamed_items, renamed_outcomes, strict=True):
                if fatal_err:
                    result.fatal_limit_error = result.fatal_limit_error or fatal_err
                if ok:
                    result.uploaded_viewkeys.append(vk)
                    result.verified_sources[vk] = entry[3]
                    result.remote_paths[vk] = remote_path
                else:
                    result.failed_viewkeys.append(vk)
                    if reason and not result.error:
                        result.error = reason
                    verify_error = verify_error or reason

        if result.failed_viewkeys and not result.error:
            result.error = verify_error or "无法确认远端文件与本地内容一致，已保留本地文件"
    finally:
        await _stop_prehashes()

    return result
