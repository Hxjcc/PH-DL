"""In-memory event bus for WebSocket real-time progress and structured logs."""

from __future__ import annotations

import asyncio
import logging
import secrets
import time
from collections import OrderedDict, deque
from datetime import datetime, timezone
from typing import Any, Callable, Deque, Dict, List, Optional, Set, Tuple

from ..db.schema import JOB_SUMMARY_URL_LIMIT
from ..parsers.xhamster import detect_site_from_url
from ..redaction import redact_diagnostic
from ..services.hls_downloader import is_hls_url
from ..services.subprocesses import has_active_real_upload_processes

logger = logging.getLogger("phdl")
_TELEMETRY_EVENTS = frozenset({"item_progress", "job_scheduler", "job_scan", "log"})
_NET_TX_WINDOW_SECONDS = 2.0
_NET_TX_MIN_SPAN_SECONDS = 0.5
_NET_TX_SAMPLE_INTERVAL_SECONDS = 0.2
_NET_TX_ACK_RATIO = 0.02
_UPLOAD_RESCALE_INTERVAL_SECONDS = 0.25


def read_linux_net_bytes(proc_net_dev_path: str = "/proc/net/dev") -> Optional[Tuple[int, int]]:
    """Sum non-loopback (rx_bytes, tx_bytes) from Linux /proc/net/dev."""
    try:
        with open(proc_net_dev_path, "r", encoding="ascii", errors="ignore") as fh:
            lines = fh.readlines()
    except OSError:
        return None
    rx_total = 0
    tx_total = 0
    found = False
    for line in lines[2:]:
        if ":" not in line:
            continue
        iface, rest = line.split(":", 1)
        iface = iface.strip()
        if not iface or iface == "lo":
            continue
        fields = rest.split()
        if len(fields) < 9:
            continue
        try:
            rx_total += int(fields[0])
            tx_total += int(fields[8])
            found = True
        except ValueError:
            continue
    return (rx_total, tx_total) if found else None


class NetTxRateMeter:
    """Estimate actual container outbound upload bandwidth from Linux NIC counters."""

    def __init__(
        self,
        *,
        reader: Callable[[], Optional[Tuple[int, int]]] = read_linux_net_bytes,
        clock: Callable[[], float] = time.monotonic,
        window_seconds: float = _NET_TX_WINDOW_SECONDS,
        min_span_seconds: float = _NET_TX_MIN_SPAN_SECONDS,
        sample_interval: float = _NET_TX_SAMPLE_INTERVAL_SECONDS,
    ) -> None:
        self._reader = reader
        self._clock = clock
        self._window_seconds = window_seconds
        self._min_span_seconds = min_span_seconds
        self._sample_interval = sample_interval
        self._samples: Deque[Tuple[float, int, int]] = deque()
        self._disabled = False

    def sample(self) -> None:
        if self._disabled:
            return
        now = self._clock()
        if self._samples and (now - self._samples[-1][0]) < self._sample_interval:
            return
        reading = self._reader()
        if reading is None:
            if not self._samples:
                self._disabled = True
            return
        rx_bytes, tx_bytes = reading
        if self._samples and (rx_bytes < self._samples[-1][1] or tx_bytes < self._samples[-1][2]):
            self._samples.clear()
        self._samples.append((now, rx_bytes, tx_bytes))
        cutoff = now - self._window_seconds
        while len(self._samples) > 2 and self._samples[1][0] <= cutoff:
            self._samples.popleft()

    def upload_ceiling_bps(self) -> Optional[float]:
        self.sample()
        if len(self._samples) < 2:
            return None
        old_ts, old_rx, old_tx = self._samples[0]
        now_ts, now_rx, now_tx = self._samples[-1]
        span = now_ts - old_ts
        if span < self._min_span_seconds:
            return None
        nic_tx_bps = max(0.0, (now_tx - old_tx) / span)
        nic_rx_bps = max(0.0, (now_rx - old_rx) / span)
        return max(0.0, nic_tx_bps - nic_rx_bps * _NET_TX_ACK_RATIO)


def public_job_item(item: Dict[str, Any]) -> Dict[str, Any]:
    temp_path = item.get("temp_path") or ""
    fmt = item.get("video_format")
    is_hls = fmt == "hls" if fmt else (
        (isinstance(temp_path, str) and temp_path.lower().endswith(".hls"))
        or is_hls_url(item.get("download_url"))
    )
    return {**item, "download_url": "", "is_hls": is_hls}


def _is_droppable_telemetry(packet: Dict[str, Any]) -> bool:
    if packet.get("type") not in _TELEMETRY_EVENTS:
        return False
    data = packet.get("data")
    return not (isinstance(data, dict) and data.get("cleared") is True)


class SubscriberQueue(asyncio.Queue[Dict[str, Any]]):
    def __init__(self) -> None:
        super().__init__(maxsize=500)
        self._needs_resync = False
        self._resync_enqueued = False

    def publish(self, packet: Dict[str, Any]) -> None:
        if self.full():
            if _is_droppable_telemetry(packet):
                return
            for index, queued in enumerate(self._queue):
                if _is_droppable_telemetry(queued):
                    del self._queue[index]
                    break
            else:
                if self.get_nowait()["type"] == "resync_required":
                    self.mark_resync_dequeued()
                self._needs_resync = True
            self.task_done()
        self.put_nowait(packet)

    def enqueue_resync_if_needed(self) -> None:
        if self._needs_resync and not self._resync_enqueued and not self.full():
            # Deliver after the remaining backlog so older state cannot overtake the refresh.
            self.put_nowait({"type": "resync_required", "data": {}})
            self._resync_enqueued = True
            self._needs_resync = False

    def mark_resync_dequeued(self) -> None:
        self._resync_enqueued = False


class EventBus:
    def __init__(
        self,
        max_logs: int = 500,
        redact: Callable[[str], str] = redact_diagnostic,
        *,
        net_tx_meter: Optional[NetTxRateMeter] = None,
        net_ceiling_active: Callable[[], bool] = has_active_real_upload_processes,
        upload_rescale_interval: float = _UPLOAD_RESCALE_INTERVAL_SECONDS,
    ) -> None:
        self._subscribers: Set[SubscriberQueue] = set()
        self._logs: Deque[Dict[str, Any]] = deque(maxlen=max_logs)
        self._boot_id: str = secrets.token_hex(4)
        self._log_seq: int = 0
        self._redact = redact
        self._live_progress: Dict[int, Dict[str, Any]] = {}
        self._raw_upload_speeds: Dict[int, float] = {}
        self._job_upload_items: Dict[int, Set[int]] = {}
        self._item_upload_job: Dict[int, int] = {}
        self._last_broadcast_upload_speed: Dict[int, float] = {}
        self._pending_upload_rescale_scale: Dict[int, float] = {}
        self._upload_rescale_timers: Dict[int, asyncio.TimerHandle] = {}
        self._upload_rescale_interval: float = max(0.0, float(upload_rescale_interval))
        self._net_tx_meter = net_tx_meter or NetTxRateMeter()
        self._net_ceiling_active = net_ceiling_active
        self._scheduler_status: Dict[int, Dict[str, Any]] = {}
        self._scan_status: Dict[int, Dict[str, Any]] = {}
        self._cancelling_jobs: Set[int] = set()
        self._job_url_sites: OrderedDict[Tuple[int, int], Tuple[str, ...]] = OrderedDict()

    def job_summary(self, job: Dict[str, Any]) -> Dict[str, Any]:
        summary = {key: value for key, value in job.items() if key not in {"params_json", "export_text"}}
        if "export_text" in job:
            summary["has_export_text"] = bool(job["export_text"])
        params = job.get("params")
        if not isinstance(params, dict) or not isinstance(params.get("urls"), list):
            return summary
        urls = params["urls"]
        raw_params = job.get("params_json")
        key = (job["id"], hash(raw_params)) if isinstance(raw_params, str) and "id" in job else None
        sites = self._job_url_sites.get(key) if key is not None else None
        if sites is None:
            found: Set[str] = set()
            for url in urls:
                if isinstance(url, str) and url:
                    found.add(detect_site_from_url(url))
                    if len(found) == 2:
                        break
            sites = tuple(sorted(found))
            if key is not None:
                self._job_url_sites[key] = sites
                if len(self._job_url_sites) > 200:
                    self._job_url_sites.popitem(last=False)
        elif key is not None:
            self._job_url_sites.move_to_end(key)
        summary_params = dict(params, url_count=len(urls), url_sites=list(sites))
        if len(urls) > JOB_SUMMARY_URL_LIMIT:
            summary_params.pop("urls")
        summary["params"] = summary_params
        return summary

    def subscribe(self) -> SubscriberQueue:
        was_empty = not self._subscribers
        q = SubscriberQueue()
        self._subscribers.add(q)
        if was_empty and self._raw_upload_speeds:
            for iid in self._raw_upload_speeds:
                entry = self._live_progress.get(iid)
                if entry is not None and entry.get("phase") == "uploading":
                    self._last_broadcast_upload_speed[iid] = float(entry.get("speed_bps") or 0.0)
        return q

    def unsubscribe(self, q: SubscriberQueue) -> None:
        self._subscribers.discard(q)
        if not self._subscribers:
            for jid in list(self._upload_rescale_timers):
                self._cancel_upload_rescale(jid)
            self._pending_upload_rescale_scale.clear()

    def broadcast(self, event_type: str, data: Any) -> None:
        if not self._subscribers:
            return
        if self._cancelling_jobs and isinstance(data, dict):
            if event_type == "job_updated" and data.get("id") in self._cancelling_jobs:
                if data.get("status") in {"queued", "scanning", "running"}:
                    return
            if event_type in {"item_updated", "job_items_changed", "item_progress"} and data.get("job_id") in self._cancelling_jobs:
                return
        if event_type == "item_updated":
            data = public_job_item(data)
        elif event_type == "job_updated" and isinstance(data, dict):
            data = self.job_summary(data)
        packet = {
            "type": event_type,
            "ts": datetime.now(timezone.utc).isoformat(timespec="milliseconds"),
            "data": data,
        }
        for q in self._subscribers:
            q.publish(packet)

    def emit_log(self, level: str, message: str, job_id: Optional[int] = None) -> None:
        lvl = (level or "INFO").upper()
        message = self._redact(message)
        self._log_seq += 1
        entry = {
            "id": self._log_seq,
            "boot_id": self._boot_id,
            "ts": datetime.now(timezone.utc).isoformat(timespec="seconds"),
            "level": lvl,
            "job_id": job_id,
            "message": message,
        }
        self._logs.append(entry)
        self.broadcast("log", entry)

        py_level = getattr(logging, lvl, logging.INFO)
        prefix = f"[Job #{job_id}] " if job_id is not None else ""
        logger.log(py_level, f"{prefix}{message}")

    @staticmethod
    def _needs_upload_rescale_broadcast(target: float, last_sent: float, scale: float) -> bool:
        return (
            abs(target - last_sent) >= max(131072.0, last_sent * 0.1)
            or (scale == 1.0 and abs(target - last_sent) > 0.5)
        )

    def _cancel_upload_rescale(self, job_id: int) -> None:
        handle = self._upload_rescale_timers.pop(job_id, None)
        if handle is not None:
            handle.cancel()
        self._pending_upload_rescale_scale.pop(job_id, None)

    def _untrack_upload_item(self, item_id: int) -> None:
        self._raw_upload_speeds.pop(item_id, None)
        self._last_broadcast_upload_speed.pop(item_id, None)
        jid = self._item_upload_job.pop(item_id, None)
        if jid is not None:
            items = self._job_upload_items.get(jid)
            if items is not None:
                items.discard(item_id)
                if not items:
                    self._job_upload_items.pop(jid, None)
                    self._cancel_upload_rescale(jid)

    def _flush_upload_rescale(self, job_id: int) -> None:
        self._upload_rescale_timers.pop(job_id, None)
        scale = self._pending_upload_rescale_scale.pop(job_id, 1.0)
        if not self._subscribers or job_id in self._cancelling_jobs:
            return
        job_uploading = self._job_upload_items.get(job_id)
        if not job_uploading:
            return
        for iid in list(job_uploading):
            entry = self._live_progress.get(iid)
            if entry is None or entry.get("job_id") != job_id or entry.get("phase") != "uploading":
                continue
            target = float(entry.get("speed_bps") or 0.0)
            last_sent = self._last_broadcast_upload_speed.get(iid)
            if last_sent is None or self._needs_upload_rescale_broadcast(target, last_sent, scale):
                self._last_broadcast_upload_speed[iid] = target
                self.broadcast("item_progress", entry)

    def _schedule_or_flush_upload_rescale(self, job_id: int, scale: float) -> None:
        if not self._subscribers or job_id in self._cancelling_jobs:
            self._cancel_upload_rescale(job_id)
            return
        self._pending_upload_rescale_scale[job_id] = scale
        if self._upload_rescale_interval <= 0.0:
            self._flush_upload_rescale(job_id)
            return
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            loop = None
        if loop is None:
            # Synchronous callers without an active event loop cannot rely on a deferred timer.
            self._flush_upload_rescale(job_id)
            return
        if job_id not in self._upload_rescale_timers:
            self._upload_rescale_timers[job_id] = loop.call_later(
                self._upload_rescale_interval,
                self._flush_upload_rescale,
                job_id,
            )

    def emit_item_progress(
        self,
        job_id: int,
        item_id: int,
        bytes_downloaded: int,
        bytes_total: int,
        speed_bps: float,
        phase: str = "downloading",
        *,
        estimated_total: bool = False,
    ) -> None:
        if job_id in self._cancelling_jobs:
            return
        norm_phase = (phase or "downloading").strip().lower()
        # Keep the Linux NIC TX baseline warm so uploads are capped immediately from tick 1.
        self._net_tx_meter.sample()
        raw_speed = max(0.0, float(speed_bps))
        if norm_phase != "uploading":
            self._untrack_upload_item(item_id)
            payload: Dict[str, Any] = {
                "job_id": job_id,
                "item_id": item_id,
                "bytes_downloaded": int(bytes_downloaded),
                "bytes_total": int(bytes_total),
                "speed_bps": round(raw_speed, 1),
                "phase": norm_phase,
            }
            if estimated_total:
                payload["estimated_total"] = True
            self._live_progress[item_id] = payload
            self.broadcast("item_progress", payload)
            return

        prev_job = self._item_upload_job.get(item_id)
        if prev_job is not None and prev_job != job_id:
            prev_items = self._job_upload_items.get(prev_job)
            if prev_items is not None:
                prev_items.discard(item_id)
                if not prev_items:
                    self._job_upload_items.pop(prev_job, None)
                    self._cancel_upload_rescale(prev_job)
        self._item_upload_job[item_id] = job_id
        job_uploading = self._job_upload_items.setdefault(job_id, set())
        job_uploading.add(item_id)
        self._raw_upload_speeds[item_id] = raw_speed
        payload = {
            "job_id": job_id,
            "item_id": item_id,
            "bytes_downloaded": int(bytes_downloaded),
            "bytes_total": int(bytes_total),
            "speed_bps": round(raw_speed, 1),
            "phase": norm_phase,
        }
        self._live_progress[item_id] = payload

        ceiling = self._net_tx_meter.upload_ceiling_bps() if self._net_ceiling_active() else None
        if ceiling is not None:
            raw_total = sum(self._raw_upload_speeds.get(iid, 0.0) for iid in job_uploading)
            scale = (ceiling / raw_total) if (raw_total > ceiling and raw_total > 0) else 1.0
            payload["speed_bps"] = round(raw_speed * scale, 1)
            self.broadcast("item_progress", payload)
            self._last_broadcast_upload_speed[item_id] = payload["speed_bps"]

            needs_peer_flush = False
            for other_id in job_uploading:
                if other_id == item_id:
                    continue
                other_entry = self._live_progress.get(other_id)
                if other_entry is None or other_entry.get("phase") != "uploading":
                    continue
                target = round(self._raw_upload_speeds.get(other_id, 0.0) * scale, 1)
                prev = float(other_entry.get("speed_bps") or 0.0)
                if target != prev:
                    self._live_progress[other_id] = {**other_entry, "speed_bps": target}
                last_sent = self._last_broadcast_upload_speed.get(other_id, prev)
                if self._needs_upload_rescale_broadcast(target, last_sent, scale):
                    needs_peer_flush = True
            if needs_peer_flush:
                self._schedule_or_flush_upload_rescale(job_id, scale)
            else:
                self._cancel_upload_rescale(job_id)
            return

        self.broadcast("item_progress", payload)
        self._last_broadcast_upload_speed[item_id] = payload["speed_bps"]

    def stop_item_upload_speed(self, item_id: int) -> None:
        """Remove a finished upload from NIC-ceiling rescaling and zero its cached speed."""
        self._untrack_upload_item(item_id)
        entry = self._live_progress.get(item_id)
        if entry is not None and entry.get("phase") == "uploading" and float(entry.get("speed_bps") or 0.0) > 0.0:
            updated = {**entry, "speed_bps": 0.0}
            self._live_progress[item_id] = updated
            jid = entry.get("job_id")
            if jid is not None and int(jid) not in self._cancelling_jobs:
                self.broadcast("item_progress", updated)

    def clear_item_progress(self, item_id: int) -> None:
        entry = self._live_progress.pop(item_id, None)
        self._untrack_upload_item(item_id)
        if entry is not None:
            jid = entry.get("job_id")
            if jid is not None and jid not in self._cancelling_jobs:
                self.broadcast("item_progress", {"job_id": int(jid), "item_id": int(item_id), "cleared": True})

    def emit_scheduler_status(self, job_id: int, status: Dict[str, Any]) -> None:
        if job_id in self._cancelling_jobs:
            return
        payload = {"job_id": int(job_id), **status}
        self._scheduler_status[int(job_id)] = payload
        self.broadcast("job_scheduler", payload)

    def clear_scheduler_status(self, job_id: int) -> None:
        if self._scheduler_status.pop(int(job_id), None) is not None:
            self.broadcast("job_scheduler", {"job_id": int(job_id), "cleared": True})

    def emit_scan_status(self, job_id: int, status: Dict[str, Any]) -> None:
        if job_id in self._cancelling_jobs:
            return
        payload = {"job_id": int(job_id), **status}
        self._scan_status[int(job_id)] = payload
        self.broadcast("job_scan", payload)

    def clear_scan_status(self, job_id: int) -> None:
        if self._scan_status.pop(int(job_id), None) is not None:
            self.broadcast("job_scan", {"job_id": int(job_id), "cleared": True})

    def clear_job_progress(self, job_id: int) -> None:
        for k in [k for k, v in self._live_progress.items() if v.get("job_id") == job_id]:
            self._live_progress.pop(k, None)
            self._untrack_upload_item(k)
        for k in list(self._job_upload_items.pop(job_id, ())):
            self._raw_upload_speeds.pop(k, None)
            self._last_broadcast_upload_speed.pop(k, None)
            self._item_upload_job.pop(k, None)
        self._cancel_upload_rescale(job_id)
        self.clear_scheduler_status(job_id)
        self.clear_scan_status(job_id)

    def set_job_cancelling(self, job_id: int) -> None:
        jid = int(job_id)
        self._cancel_upload_rescale(jid)
        if jid not in self._cancelling_jobs:
            self._cancelling_jobs.add(jid)
            self.broadcast("job_cancelling", {"job_id": jid, "cancelling": True})

    def clear_job_cancelling(self, job_id: int) -> None:
        jid = int(job_id)
        if jid in self._cancelling_jobs:
            self._cancelling_jobs.remove(jid)
            self.broadcast("job_cancelling", {"job_id": jid, "cancelling": False})

    def cancelling_jobs_snapshot(self) -> List[int]:
        return sorted(self._cancelling_jobs)

    def recent_logs(self, limit: int = 200) -> List[Dict[str, Any]]:
        if limit <= 0:
            return []
        return list(self._logs)[-limit:]

    def clear_logs(self) -> Dict[str, Any]:
        self._logs.clear()
        return {"boot_id": self._boot_id, "through_id": self._log_seq}

    def live_progress_snapshot(self) -> Dict[int, Dict[str, Any]]:
        return dict(self._live_progress)

    def scheduler_status_snapshot(self) -> Dict[int, Dict[str, Any]]:
        return dict(self._scheduler_status)

    def scan_status_snapshot(self) -> Dict[int, Dict[str, Any]]:
        return dict(self._scan_status)
