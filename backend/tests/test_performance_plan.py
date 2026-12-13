"""Performance guardrails for job snapshots, SQLite, transfers and realtime delivery."""

import asyncio
import logging
import queue
import sqlite3
import threading
import time
from collections import Counter
from contextlib import closing, contextmanager
from types import SimpleNamespace

import aiohttp
import pytest
from aiohttp import web
from aiohttp.test_utils import TestServer

from app.api.jobs import get_job_detail
from app.api.videos import list_videos
from app.config import EnvSettings, RuntimeSettings
from app.db.database import Database
from app.db.repo import Repository
from app.db.schema import MIGRATIONS, SCHEMA_SQL, SCHEMA_VERSION
from app.engine import task_manager
from app.engine.disk_scheduler import AdaptiveDiskScheduler, GIB, MIB, SmartUploadPool, UploadQueuedItem
from app.engine.events import EventBus, SubscriberQueue
from app.main import _LogListener, _LogQueueHandler, create_app
from app.parsers.http_session import TaskHttpContext
from app.parsers.video import VideoDetail
from app.services import downloader, hls_downloader as hls, uploader
from app.services.downloader import DownloadDiskBudget, DownloadOutcome, _DiskSpaceError
from tests.media_fixtures import mp4_payload
from tests.test_download_performance import hls_args
from tests.test_hls_regressions import hls_download_args


@pytest.fixture
async def repo(tmp_path):
    db = Database(tmp_path / "review.db")
    await db.connect()
    try:
        yield Repository(db)
    finally:
        await db.close()


async def test_job_detail_guards_the_real_size_while_scanning(repo):
    urls = [f"https://example.org/{i}" for i in range(501)]
    jid = (await repo.create_job("manual_urls", "fixture", {"urls": urls}))["id"]
    await repo.update_job(jid, status="scanning", export_text="link")
    container = SimpleNamespace(repo=repo, events=EventBus())
    await repo.add_job_items_batch(jid, [{"page_url": url} for url in urls[:500]])
    full = await get_job_detail(jid, container)
    assert not full["paginated"] and len(full["items"]) == 500
    assert "export_text" not in full["job"] and "params_json" not in full["job"]
    await repo.add_job_items_batch(jid, [{"page_url": urls[500]}])
    page = await get_job_detail(jid, container)
    assert page["job"]["total_items"] == 0
    assert page["paginated"] and len(page["items"]) == 50 and page["total_all"] == 501
    assert page["job"]["params"]["url_count"] == 501 and "urls" not in page["job"]["params"]
    assert (await get_job_detail(jid, container, include_export=True))["job"] == {**page["job"], "export_text": "link"}


async def test_snapshot_revision_and_noop_writes(repo):
    job = await repo.create_job("manual_target", "fixture", {})
    item, = await repo.add_job_items_batch(job["id"], [{"viewkey": "a"}])
    async with repo.db.read():
        result = await asyncio.wait_for(
            repo.update_job_item(item["id"], status="done", error_message="password=private"), 1,
        )
    assert result["revision"] == item["revision"] + 1
    assert result == await repo.get_job_item(item["id"]) and "private" not in result["error_message"]
    assert await repo.update_job_item(-1, status="done") is None
    first = await repo.recalculate_job_counts(job["id"])
    assert first["uploaded_items"] == first["total_items"] == 1
    before = repo.db.conn.total_changes
    assert await repo.recalculate_job_counts(job["id"]) == first
    assert await repo.recalculate_job_counts(job["id"], only_changed=True) is None
    assert repo.db.conn.total_changes == before


@pytest.mark.parametrize("status", ["baseline", "downloaded", "uploaded"])
async def test_idempotent_baseline_still_enriches_existing_rows(repo, status):
    await repo.upsert_video("a", title="A", uploader="alice", status=status, local_path="kept", remote_path="remote")
    row = {"viewkey": "a", "site": "pornhub", "uploader": "alice", "title": "A", "target_type": "model"}
    before = repo.db.conn.total_changes
    await repo.db.execute("PRAGMA wal_checkpoint(TRUNCATE)")
    await repo.upsert_videos_batch([row, dict(row, force_status=True)])
    assert repo.db.conn.total_changes == before
    assert repo.db.db_path.with_suffix(".db-wal").stat().st_size == 0
    incoming = dict(row, uploader="favorites", target_type="favorites", published_at="2025-01-01",
                    duration_seconds=16, uploader_display_name="Alice")
    await repo.upsert_videos_batch([incoming, incoming])
    assert repo.db.conn.total_changes == before + 1
    video = await repo.get_video("a")
    assert video["published_at"] == "2025-01-01" and video["duration_seconds"] == 16
    assert video["uploader_display_name"] == "Alice" and video["uploader"] == "alice"
    assert video["status"] == status and video["local_path"] == "kept" and video["remote_path"] == "remote"
    if status == "uploaded":
        version = repo.db.video_meta_version
        await repo.clear_uploaded_local_path("a", "kept")
        assert (await repo.get_video("a"))["local_path"] == "" and repo.db.video_meta_version == version


async def test_metadata_batch_rolls_back_both_tables(repo):
    jid = (await repo.create_job("enrich_metadata", "rollback", {}))["id"]
    await repo.upsert_videos_batch([{"viewkey": "a"}, {"viewkey": "b"}])
    rows = await repo.add_job_items_batch(jid, [{"viewkey": "a"}, {"viewkey": "b"}], return_ids_only=True)
    await repo.db.execute(
        """CREATE TRIGGER reject_second BEFORE UPDATE ON job_items WHEN NEW.viewkey='b'
           BEGIN SELECT RAISE(ABORT, 'test rollback'); END"""
    )
    with pytest.raises(sqlite3.IntegrityError, match="test rollback"):
        await repo.apply_baseline_metadata_batch([
            dict(item_id=row["id"], viewkey=row["viewkey"], status="done", quality="720", file_size=100)
            for row in rows
        ])
    assert all(row["status"] == "pending" for row in await repo.list_job_items(jid))
    assert all(row["quality"] == "" for row in await repo.get_videos_by_viewkeys(["a", "b"]))


async def test_v18_history_reader_isolation_and_query_plan(tmp_path):
    path = tmp_path / "v17.db"
    with closing(sqlite3.connect(path)) as conn:
        conn.executescript(SCHEMA_SQL)
        for version, commands in MIGRATIONS:
            if version <= 17:
                for sql in commands:
                    conn.execute(sql)
        conn.execute("PRAGMA user_version=17")
        conn.commit()
    db = Database(path)
    await db.connect()
    try:
        assert await db.schema_version() == SCHEMA_VERSION
        repo = Repository(db)
        await repo.upsert_video("sample", quality="720")
        async with db.history_read() as hist:
            assert hist is not db.read_conn and hist.in_transaction
            assert (await db.fetch_one("PRAGMA query_only", conn=hist))["query_only"] == 1
            assert (await asyncio.wait_for(repo.get_video("sample"), 1))["quality"] == "720"
            plan = await db.fetch_all(
                "EXPLAIN QUERY PLAN SELECT * FROM videos WHERE quality=? ORDER BY published_at DESC, "
                "COALESCE(downloaded_at, uploaded_at, created_at) DESC, viewkey DESC LIMIT 30", ("720",), conn=hist,
            )
            assert "idx_videos_quality_published" in str(plan) and "TEMP B-TREE" not in str(plan)
        async with db.read():
            assert (await asyncio.wait_for(repo.query_videos(search="sample"), 1))[1] == 1
    finally:
        await db.close()
    with pytest.raises(ValueError):
        await hist.execute("SELECT 1")


@pytest.mark.parametrize("free,limited", [(7, True), (3, True), (20, False)])
async def test_hls_low_disk_serializes_unknown_sizes(tmp_path, free, limited):
    sched = AdaptiveDiskScheduler(
        tmp_path, DownloadDiskBudget(tmp_path, 2 * GIB), max_downloads=4, max_uploads=1,
        min_free_disk_gb=2, disk_usage_fn=lambda _: SimpleNamespace(free=free * GIB),
    )
    flush = asyncio.Event()
    args = dict(will_upload=True, is_hls=True, cancel_event=asyncio.Event(), on_request_flush=flush.set)
    assert (await sched.acquire_download_slot(**args))[0]
    second = asyncio.create_task(sched.acquire_download_slot(**args))
    if limited:
        await asyncio.wait_for(flush.wait(), 1)
        assert not second.done()
        await sched.release_download_slot()
    assert (await asyncio.wait_for(second, 1))[0]
    assert sched.active_downloads == (1 if limited else 2)


async def test_hls_remux_reservation_retry_reuses_raw_stream(tmp_path, monkeypatch):
    hits = []

    async def serve(request):
        if request.path.endswith(".m3u8"):
            return web.Response(text="#EXTM3U\n#EXTINF:1,\nfirst.ts\n#EXT-X-ENDLIST\n")
        hits.append(request.path)
        return web.Response(body=mp4_payload())

    @contextmanager
    def reserve(size):
        if size:
            raise _DiskSpaceError("no room", required_bytes=size)
        yield lambda _: None

    async def remux(**kwargs):
        kwargs["output_path"].write_bytes(mp4_payload())
        return True, ""

    monkeypatch.setattr(hls.shutil, "which", lambda _: "ffmpeg")
    monkeypatch.setattr(hls, "_remux_stream_to_mp4", remux)
    app = web.Application()
    app.router.add_get("/{path:.*}", serve)
    async with TestServer(app) as server, aiohttp.ClientSession() as session:
        args = hls_download_args(tmp_path, session=session, playlist_url=str(server.make_url("/stream.m3u8")))
        result = await hls.download_hls_to_mp4(**args, disk_budget=SimpleNamespace(reserve=reserve))
        assert result.disk_wait_bytes == len(mp4_payload())
        assert (result.temp_path / "stream.mp4").read_bytes() == mp4_payload()
        assert hls._read_hls_manifest(result.temp_path)["completed_segments"] == 1
        assert (await hls.download_hls_to_mp4(**args, partial_path=result.temp_path)).success
    assert hits == ["/first.ts"]


async def test_rclone_mkdir_is_shared_isolated_and_retryable(tmp_path, monkeypatch):
    settings = RuntimeSettings(min_file_size_bytes=16)
    cache = uploader.UploadSessionCache()
    counts = Counter()
    blocked, release = asyncio.Event(), asyncio.Event()

    async def command(cmd, **kwargs):
        if cmd[1] == "listremotes":
            counts["type"] += 1
            return 0, "pikpak: pikpak", ""
        if cmd[1] == "mkdir":
            name = cmd[2].split("/")[-1]
            counts[name] += 1
            if name == "slow":
                blocked.set()
                await release.wait()
            if name == "retry" and counts[name] == 1:
                return 1, "", "fixture mkdir failure"
        return 0, "", ""

    async def verify(*args, **kwargs):
        return uploader._RemoteVerification(True)

    monkeypatch.setattr(uploader, "_run_cmd", command)
    monkeypatch.setattr(uploader, "_verify_remote_file_detailed", verify)

    async def upload(folder, name, stop=None):
        path = tmp_path / f"{name}.mp4"
        path.write_bytes(mp4_payload())
        return await uploader.upload_file_batch(tmp_path, folder, {name: path}, settings, stop, session_cache=cache)

    stop = asyncio.Event()
    one = asyncio.create_task(upload("slow", "a", stop))
    await asyncio.wait_for(blocked.wait(), 2)
    two = asyncio.create_task(upload("slow", "b"))
    try:
        assert (await asyncio.wait_for(upload("fast", "c"), 2)).uploaded_viewkeys == ["c"]
        stop.set()
        assert (await asyncio.wait_for(one, 1)).failed_viewkeys == ["a"]
        assert not two.done()
    finally:
        release.set()
        await asyncio.gather(one, two)
    assert two.result().uploaded_viewkeys == ["b"] and counts["slow"] == 1
    assert (await upload("retry", "d")).failed_viewkeys == ["d"]
    assert (await upload("retry", "e")).uploaded_viewkeys == ["e"]
    assert counts["retry"] == 2 and counts["type"] == 1 and not cache.mkdir_tasks


async def test_paced_requests_recheck_new_cooldown():
    ctx = TaskHttpContext(min_request_interval=0.15, retry_delay_base=0)
    sent = []

    async def send():
        await ctx._wait_for_pacing_and_cooldown()
        sent.append(time.monotonic())

    tasks = [asyncio.create_task(send()) for _ in range(3)]
    await asyncio.sleep(0.025)
    await ctx._extend_cooldown(kind="429", retry_num=0, base=0.3, cap=0.3)
    await asyncio.gather(*tasks)
    assert sent[0] < ctx._cooldown_until <= min(sent[1:])


async def test_streamed_uploads_share_progress_throttle(repo, tmp_path, monkeypatch):
    env = EnvSettings(data_dir=tmp_path)
    env.ensure_dirs()
    events = EventBus()
    manager = task_manager.TaskManager(env, repo, events)
    jid = (await repo.create_job("manual_urls", "local", {}))["id"]
    specs = []
    for i in range(24):
        path = env.downloads_dir / f"{i}.mp4"
        path.write_bytes(mp4_payload())
        specs.append(dict(viewkey=f"key{i}", local_path=str(path), uploader="demo", upload_requested=True))
    rows = await repo.add_job_items_batch(jid, specs)
    recalc = repo.recalculate_job_counts
    calls = []

    async def count(*args, **kwargs):
        calls.append(args[0])
        return await recalc(*args, **kwargs)

    async def upload(**kwargs):
        uploaded = []
        for key, path in kwargs["files_by_viewkey"].items():
            await kwargs["on_file_verified"](key, uploader.file_snapshot(path), f"cloud:{path.name}", "cloud:")
            uploaded.append(key)
        return uploader.UploadBatchResult(uploaded_viewkeys=uploaded)

    monkeypatch.setattr(repo, "recalculate_job_counts", count)
    monkeypatch.setattr(task_manager, "upload_file_batch", upload)
    monkeypatch.setattr(task_manager, "time", SimpleNamespace(monotonic=lambda: 100.0))
    queue = events.subscribe()
    settings = RuntimeSettings(min_file_size_bytes=16, max_pending_upload_files=3, upload_batch_size=10)
    async with TaskHttpContext() as ctx:
        await asyncio.wait_for(manager._run_download_upload_pipeline(
            jid, [row["id"] for row in rows], settings, ctx, auto_upload=True,
        ), 10)
    pending = [packet["data"]["pending_uploads"] for packet in queue._queue
               if packet["type"] == "job_scheduler" and not packet["data"].get("cleared")]
    assert max(pending) == settings.max_pending_upload_files and pending[-1] == 0
    updates = [packet["data"] for packet in queue._queue if packet["type"] == "job_updated"]
    assert len(calls) <= 3
    assert updates[-1]["uploaded_items"] == len(rows)
    assert updates[-1]["revision"] == (await repo.get_job(jid))["revision"]


def test_resync_queue_coalesces_under_sustained_pressure():
    q = SubscriberQueue()

    def consume():
        packet = q.get_nowait()
        q.task_done()
        if packet["type"] == "resync_required":
            q.mark_resync_dequeued()
        q.enqueue_resync_if_needed()
        return packet["type"]

    for _ in range(2):
        for i in range(500):
            q.publish({"type": "item_updated", "data": {"id": i}})
        for i in range(200):
            q.publish({"type": "item_updated", "data": {"id": 500 + i}})
            consume()
        assert sum(p["type"] == "resync_required" for p in q._queue) == 1
        delivered = []
        while not q.empty():
            delivered.append(consume())
        assert delivered[-1] == "resync_required" and delivered.count("resync_required") <= 2


async def test_upload_pool_ages_small_groups_and_separates_large_files(tmp_path):
    scheduler = AdaptiveDiskScheduler(
        tmp_path, DownloadDiskBudget(tmp_path, 0), max_downloads=2, max_uploads=1, min_free_disk_gb=0,
    )
    pool = SmartUploadPool(scheduler, batch_trigger_size=10, chunk_size=4)
    stop = asyncio.Event()
    for index, size in enumerate([10, 150, 30, 200]):
        await pool.put(UploadQueuedItem(
            index, str(index), "demo", tmp_path, tmp_path / f"{index}.mp4",
            file_size=size * MIB, enqueued_at=time.monotonic() - 4,
        ))
    for expected in ([0, 2], [1], [3]):
        batch = await asyncio.wait_for(pool.take_next_chunk(stop), 1)
        assert [entry.item_id for entry in batch] == expected


async def test_pending_capacity_wait_is_cancellable_without_leaking_bytes(tmp_path):
    scheduler = AdaptiveDiskScheduler(
        tmp_path, DownloadDiskBudget(tmp_path, 0), max_downloads=2, max_uploads=1,
        min_free_disk_gb=0, max_pending_upload_files=1,
    )
    stop, flush = asyncio.Event(), asyncio.Event()
    assert await scheduler.acquire_pending_capacity(stop, size_bytes=30)
    waiter = asyncio.create_task(scheduler.acquire_pending_capacity(stop, flush.set, size_bytes=40))
    await asyncio.wait_for(flush.wait(), 1)
    stop.set()
    assert not await asyncio.wait_for(waiter, 1)
    assert scheduler.pending_upload_count == 1 and scheduler.pending_upload_bytes == 30
    await scheduler.on_upload_discarded(1, 30)
    assert scheduler.pending_upload_count == scheduler.pending_upload_bytes == 0


async def test_retry_pass_streams_and_excludes_non_retryable_hls(repo, tmp_path, monkeypatch):
    env = EnvSettings(data_dir=tmp_path)
    env.ensure_dirs()
    manager = task_manager.TaskManager(env, repo, EventBus())
    jid = (await repo.create_job("manual_urls", "retry", {}))["id"]
    rows = await repo.add_job_items_batch(jid, [
        dict(viewkey=key, page_url=f"https://www.pornhub.com/view_video.php?viewkey={key}",
             download_url=f"https://cdn.example/{key}.m3u8", uploader="demo", title=key)
        for key in ("first", "second", "unsupported")
    ])
    first_downloading = asyncio.Event()
    parsed = []

    async def fail(**kwargs):
        return DownloadOutcome(False, retryable=kwargs["viewkey"] != "unsupported", error="fixture")

    async def details(ctx, items, selectors, **kwargs):
        assert len(items) == 1
        url = items[0][0]
        key = url.split("=")[-1]
        parsed.append(key)
        if key == "second":
            await asyncio.wait_for(first_downloading.wait(), 2)
        return [VideoDetail(key, key, url, url, download_url=f"https://cdn.example/{key}.mp4", quality="720")]

    async def download(**kwargs):
        if kwargs["viewkey"] == "first":
            first_downloading.set()
        return DownloadOutcome(True, local_path=tmp_path / "sample.mp4", file_size=100)

    monkeypatch.setattr(task_manager, "fetch_video_details_batch", details)
    monkeypatch.setattr(task_manager, "download_hls_to_mp4", fail)
    monkeypatch.setattr(task_manager, "download_mp4_with_resume", download)
    async with TaskHttpContext() as ctx:
        _, failed = await manager._run_download_upload_pipeline(
            jid, [row["id"] for row in rows], RuntimeSettings(min_free_disk_gb=0), ctx, auto_upload=False,
        )
    assert sorted(parsed) == ["first", "second"]
    assert failed == {"demo": [rows[-1]["page_url"]]}
    assert [row["status"] for row in await repo.list_job_items(jid)] == ["downloaded", "downloaded", "failed"]


async def test_metadata_pages_keep_total_and_resume_without_replaying_completed(repo, tmp_path, monkeypatch):
    env = EnvSettings(data_dir=tmp_path)
    env.ensure_dirs()
    events = EventBus()
    manager = task_manager.TaskManager(env, repo, events)
    records = [
        dict(viewkey=f"xh{i:04}", site="xhamster", video_page_url=f"https://xhamster.com/videos/title-xh{i:04}")
        for i in range(607)
    ]
    await repo.upsert_videos_batch(records)
    jid = (await repo.create_job("enrich_metadata", "metadata", {"limit": 605}))["id"]
    seen, pages = [], []
    add = repo.add_job_items_batch

    async def capture(job, specs, **kwargs):
        result = await add(job, specs, **kwargs)
        pages.append(len(result))
        assert set(result[0]) == {"id", "viewkey"}
        return result

    async def fetch(ctx, items, *args, **kwargs):
        if len(seen) == 300 and not cancelled_once.is_set():
            cancelled_once.set()
            ctx.cancel_event.set()
            return []
        details = []
        for url, _, _ in items:
            key = url.split("-")[-1]
            seen.append(key)
            details.append(VideoDetail(key, key, url, url, quality="720", download_url="https://cdn.example/a.m3u8"))
        return details

    cancelled_once = asyncio.Event()
    monkeypatch.setattr(repo, "add_job_items_batch", capture)
    monkeypatch.setattr(task_manager, "fetch_video_details_batch", fetch)
    subscriber = events.subscribe()
    await manager._run_job(jid)
    assert (await repo.get_job(jid))["status"] == "cancelled" and pages == [300, 300]
    assert (await manager.resume_job_in_place(jid))[2] == 200
    await manager._run_job(jid)
    assert pages == [300, 300, 5] and seen == [record["viewkey"] for record in records[:605]]
    job = await repo.get_job(jid)
    assert job["total_items"] == job["done_items"] == 605 and job["status"] == "completed"
    totals = {p["data"]["total_items"] for p in subscriber._queue
              if p["type"] == "job_updated" and p["data"]["status"] == "running"}
    assert totals == {605}


async def test_logging_lifespan_shares_listener_then_drains_and_detaches(tmp_path):
    env = EnvSettings(data_dir=tmp_path, admin_password="test-admin-password", secret_key="test-only")
    one, two = create_app(env), create_app(env)
    logger = logging.getLogger("phdl")
    async with one.router.lifespan_context(one):
        async with two.router.lifespan_context(two):
            handler, = [h for h in logger.handlers if isinstance(h, _LogQueueHandler)]
            thread = handler.listener._thread
            assert thread.is_alive()
        assert thread.is_alive()
        logger.info("drain this record")
    assert not thread.is_alive() and handler not in logger.handlers
    assert "drain this record" in (env.logs_dir / "phdl.log").read_text(encoding="utf-8")
    bounded = _LogQueueHandler(_LogListener(queue.Queue(1)), False)
    for _ in range(2):
        bounded.enqueue(logging.makeLogRecord({"msg": "test"}))
    assert bounded.dropped == 1


async def test_checkpoint_thread_writes_an_immutable_snapshot(tmp_path, monkeypatch):
    loop = asyncio.get_running_loop()
    started, release = asyncio.Event(), threading.Event()
    main_thread = threading.get_ident()
    captured = []

    def write(path, snapshot):
        assert threading.get_ident() != main_thread
        loop.call_soon_threadsafe(started.set)
        assert release.wait(3)
        captured.append(snapshot.completed_ranges)

    monkeypatch.setattr(downloader, "_write_checkpoint", write)
    ranges = [[0, 5]]
    checkpoint = downloader.DownloadCheckpoint("vk", "720", "", "", "", 10, ranges)
    task = asyncio.create_task(downloader._save_checkpoint(tmp_path / "file.tmp", checkpoint))
    try:
        await asyncio.wait_for(started.wait(), 2)
        ranges[0][1] = 10
        task.cancel()
        await asyncio.sleep(0)
        assert not task.done()
    finally:
        release.set()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert captured == [[[0, 5]]]


@pytest.mark.parametrize("padding", [0, 65536])
async def test_hls_offload_threshold_and_no_duplicate_final_manifest(tmp_path, monkeypatch, padding):
    main_thread = threading.get_ident()
    parse = hls._parse_and_fingerprint_playlist
    save = hls._write_hls_manifest_atomic
    writes = []

    def parse_checked(*args):
        assert (threading.get_ident() != main_thread) == bool(padding)
        return parse(*args)

    def save_checked(path, meta):
        assert threading.get_ident() != main_thread
        writes.append(meta["completed_segments"])
        save(path, meta)

    async def serve(request):
        if request.path.endswith(".m3u8"):
            return web.Response(text="#EXTM3U\n#" + "x" * padding + "\n#EXTINF:1,\na.ts\n#EXT-X-ENDLIST\n")
        return web.Response(body=b"segment")

    monkeypatch.setattr(hls, "_parse_and_fingerprint_playlist", parse_checked)
    monkeypatch.setattr(hls, "_write_hls_manifest_atomic", save_checked)
    app = web.Application()
    app.router.add_get("/{path:.*}", serve)
    async with TestServer(app) as server, aiohttp.ClientSession() as session:
        outcome = await hls._download_hls_aiohttp(**hls_args(server, session, tmp_path / "folder"))
    assert outcome.ok and writes == [0, 1]


async def test_event_bus_coalesces_upload_rescale_broadcasts_and_cleans_timers():
    bus = EventBus(upload_rescale_interval=0.04)
    ceiling_bps = 60.0 * MIB
    bus._net_tx_meter.upload_ceiling_bps = lambda: ceiling_bps  # type: ignore[method-assign]
    bus._net_ceiling_active = lambda: True  # type: ignore[method-assign]
    sub = bus.subscribe()

    # 1. Startup burst of 12 concurrent uploads must emit 12 immediate ticks (not O(N^2) = 78),
    # while live_progress_snapshot() stays immediately calibrated to the 60 MiB/s ceiling.
    for iid in range(1, 13):
        bus.emit_item_progress(1, iid, 16 * MIB, 256 * MIB, 80 * MIB, phase="uploading")

    snap = bus.live_progress_snapshot()
    assert sum(snap[iid]["speed_bps"] for iid in range(1, 13)) == pytest.approx(60 * MIB, rel=0.01)
    assert all(snap[iid]["speed_bps"] == pytest.approx(5 * MIB, rel=0.01) for iid in range(1, 13))
    assert sub.qsize() == 12
    assert set(bus._upload_rescale_timers) == {1}

    # After the coalescing window flushes, peers whose speed shifted >=10% converge in one batch
    # (items 1..10 drop from >=6 MiB/s to 5 MiB/s; item 11 is at 60/11=5.45 MiB/s (<10% delta) and item 12 is 5 MiB/s).
    await asyncio.sleep(0.08)
    assert not bus._upload_rescale_timers
    events = []
    while not sub.empty():
        events.append(sub.get_nowait())
    assert len(events) == 22
    latest = {ev["data"]["item_id"]: ev["data"]["speed_bps"] for ev in events if ev["type"] == "item_progress"}
    assert sum(latest[iid] for iid in range(1, 13)) == pytest.approx((60 + 5 / 11) * MIB, rel=0.01)
    assert all(latest[iid] == pytest.approx(5 * MIB, rel=0.01) for iid in (*range(1, 11), 12))
    assert latest[11] == pytest.approx((60 / 11) * MIB, rel=0.01)

    # 2. If all active items tick on their own within the window at the new ceiling, the pending timer self-cancels
    # with zero redundant peer rescale broadcasts.
    ceiling_bps = 120.0 * MIB
    for iid in range(1, 13):
        bus.emit_item_progress(1, iid, 32 * MIB, 256 * MIB, 80 * MIB, phase="uploading")
    assert not bus._upload_rescale_timers
    assert sub.qsize() == 12
    await asyncio.sleep(0.06)
    assert sub.qsize() == 12
    while not sub.empty():
        sub.get_nowait()

    # 3. Stopping an upload prevents a pending rescale timer from rebroadcasting the stopped item,
    # and cancelling / unsubscribing tears down pending timers cleanly.
    ceiling_bps = 30.0 * MIB
    bus.emit_item_progress(1, 1, 48 * MIB, 256 * MIB, 80 * MIB, phase="uploading")
    assert 1 in bus._upload_rescale_timers
    bus.stop_item_upload_speed(2)
    await asyncio.sleep(0.08)
    post_stop = []
    while not sub.empty():
        post_stop.append(sub.get_nowait())
    item2_speeds = [ev["data"]["speed_bps"] for ev in post_stop if ev["type"] == "item_progress" and ev["data"]["item_id"] == 2]
    assert item2_speeds == [0.0]

    ceiling_bps = 12.0 * MIB
    bus.emit_item_progress(1, 1, 64 * MIB, 256 * MIB, 80 * MIB, phase="uploading")
    assert 1 in bus._upload_rescale_timers
    bus.set_job_cancelling(1)
    assert not bus._upload_rescale_timers
    bus.clear_job_progress(1)
    assert not bus._job_upload_items and not bus._raw_upload_speeds and not bus._last_broadcast_upload_speed
    bus.clear_job_cancelling(1)

    # Unsubscribing the last listener also cancels pending timers.
    bus.emit_item_progress(2, 201, 16 * MIB, 256 * MIB, 80 * MIB, phase="uploading")
    bus.emit_item_progress(2, 202, 16 * MIB, 256 * MIB, 80 * MIB, phase="uploading")
    assert 2 in bus._upload_rescale_timers
    bus.unsubscribe(sub)
    assert not bus._upload_rescale_timers
    bus.clear_job_progress(2)


def test_full_log_queue_stop_drops_one_and_closes_only_after_sink_returns():
    entered, release, closed = threading.Event(), threading.Event(), threading.Event()

    class Sink(logging.Handler):
        def emit(self, record):
            entered.set()
            release.wait(5)

        def close(self):
            closed.set()
            super().close()

    listener = _LogListener(queue.Queue(1), Sink())
    producer = _LogQueueHandler(listener, False)
    listener.enqueue_timeout = listener.stop_timeout = 0.02
    listener.start()
    thread = listener._thread
    try:
        producer.enqueue(logging.makeLogRecord({"msg": "blocked"}))
        assert entered.wait(1)
        producer.enqueue(logging.makeLogRecord({"msg": "queued"}))
        started = time.monotonic()
        listener.stop()
        assert time.monotonic() - started < 1
        assert thread.is_alive() and not closed.is_set()
        assert producer.dropped == 1
    finally:
        release.set()
        thread.join(2)
        producer.close()
    assert closed.is_set() and not thread.is_alive()
    assert listener.queue.unfinished_tasks == 0


@pytest.mark.parametrize("fault", ["recover_interrupted_jobs", "restore_queued_jobs", "start", "aclose"])
async def test_lifespan_closes_all_db_connections_on_failure(tmp_path, monkeypatch, fault):
    from app.services.playback import PlaybackService

    dbs = []
    connect = Database.connect

    async def capture(db):
        await connect(db)
        dbs.append(db)

    async def fail(*args):
        raise RuntimeError("fixture failure")

    monkeypatch.setattr(Database, "connect", capture)
    if fault == "start":
        def fail_start(self):
            raise RuntimeError("fixture failure")
        monkeypatch.setattr(PlaybackService, "start", fail_start)
    elif fault == "aclose":
        close = PlaybackService.aclose

        async def close_then_fail(self):
            await close(self)
            await fail()
        monkeypatch.setattr(PlaybackService, "aclose", close_then_fail)
    else:
        owner = Repository if fault == "recover_interrupted_jobs" else task_manager.TaskManager
        monkeypatch.setattr(owner, fault, fail)
    app = create_app(EnvSettings(data_dir=tmp_path, admin_password="test-admin-password"))
    with pytest.raises(RuntimeError, match="fixture failure"):
        async with app.router.lifespan_context(app):
            assert fault == "aclose"
    db, = dbs
    assert db._conn is db._read_conn is db._history_read_conn is None


async def test_future_schema_is_rejected_before_any_ddl(tmp_path):
    path = tmp_path / "future.db"
    with closing(sqlite3.connect(path)) as con:
        con.execute("CREATE TABLE future(value TEXT)")
        con.execute("INSERT INTO future VALUES ('keep')")
        con.execute(f"PRAGMA user_version={SCHEMA_VERSION + 1}")
        con.commit()
        schema = con.execute("SELECT * FROM sqlite_schema").fetchall()
    db = Database(path)
    with pytest.raises(RuntimeError, match=rf"{SCHEMA_VERSION + 1}.*{SCHEMA_VERSION}"):
        await db.connect()
    assert db._conn is None
    with closing(sqlite3.connect(path)) as con:
        assert con.execute("SELECT * FROM sqlite_schema").fetchall() == schema
        assert con.execute("SELECT * FROM future").fetchall() == [("keep",)]
        assert con.execute("PRAGMA user_version").fetchone()[0] == SCHEMA_VERSION + 1


async def test_history_with_metadata_uses_independent_reader(repo):
    await repo.upsert_video("fixture", uploader="alice")
    async with repo.db.read():
        result = await asyncio.wait_for(list_videos(
            site="", search="", uploader="", status="", quality="", time_range="",
            sort_by="activity", page=1, page_size=30, include_meta=True, container=SimpleNamespace(repo=repo),
        ), 2)
    assert result["total"] == result["stats"]["total"] == 1
    assert result["facets"]["uploaders"] == ["alice"]


@pytest.mark.parametrize("renamed", [False, True])
async def test_failed_verified_callback_drains_its_siblings(tmp_path, monkeypatch, renamed):
    from unittest.mock import AsyncMock

    files = {key: tmp_path / f"{key}.mp4" for key in ("a", "b")}
    for path in files.values():
        path.write_bytes(mp4_payload())
    monkeypatch.setattr(uploader, "detect_remote_type", AsyncMock(return_value="local"))
    monkeypatch.setattr(uploader, "_run_cmd", AsyncMock(return_value=(0, "", "")))
    monkeypatch.setattr(uploader, "_verify_remote_file_detailed", AsyncMock(return_value=uploader._RemoteVerification(True)))
    entered = asyncio.Event()
    calls = []

    async def verified(key, *args):
        if key == "a":
            await entered.wait()
            raise RuntimeError("commit failed")
        try:
            entered.set()
            await asyncio.sleep(10)
            calls.append("late write")
        finally:
            await asyncio.sleep(0)
            calls.append("closed")

    before = asyncio.all_tasks()
    with pytest.raises(RuntimeError, match="commit failed"):
        await asyncio.wait_for(uploader.upload_file_batch(
            tmp_path, "sample", files, RuntimeSettings(min_file_size_bytes=16),
            on_file_verified=verified, remote_names_by_viewkey={"a": "x.mp4", "b": "y.mp4"} if renamed else {},
        ), 3)
    assert calls == ["closed"]
    await asyncio.sleep(0)
    assert not (asyncio.all_tasks() - before)


async def test_large_job_list_returns_compact_summaries_including_legacy_rows(tmp_path):
    import json
    import tracemalloc

    urls = [f"https://www.pornhub.com/view_video.php?viewkey={i}" for i in range(2999)] + [
        "https://xhamster.com/videos/fixture-xhClip01",
    ]
    path = tmp_path / "jobs.db"
    with closing(sqlite3.connect(path)) as con:
        con.executescript(SCHEMA_SQL)
        for version, statements in MIGRATIONS:
            if version < 20:
                for sql in statements:
                    con.execute(sql)
        con.execute("PRAGMA user_version=19")
        con.execute("INSERT INTO jobs(kind, params_json, created_at) VALUES('manual_urls', ?, '')", (json.dumps({"urls": urls}),))
        con.commit()
    db = Database(path)
    await db.connect()
    try:
        repo = Repository(db)
        exports = "\n".join(urls)
        for i in range(12):
            job = await repo.create_job("manual_urls", str(i), {"urls": urls})
            await repo.update_job(job["id"], export_text=exports)
        await repo.merge_job_params(job["id"], {"batch_name": "edited"})
        short = await repo.create_job("manual_urls", "short", {"urls": urls[:64]})
        tracemalloc.start()
        try:
            rows = await repo.list_jobs()
            peak = tracemalloc.get_traced_memory()[1]
        finally:
            tracemalloc.stop()
        assert peak < len(exports) * 12
        assert len(rows) == 14 and all("export_text" not in r and "params_json" not in r for r in rows)
        by_id = {r["id"]: r for r in rows}
        for row in rows:
            if row["id"] == short["id"]:
                assert row["params"]["urls"] == urls[:64]
            else:
                assert row["params"]["url_count"] == 3000 and "urls" not in row["params"]
                assert row["params"]["url_sites"] == ["pornhub", "xhamster"]
        assert by_id[job["id"]]["params"]["batch_name"] == "edited"
        assert by_id[job["id"]]["has_export_text"] is True
        assert (await repo.get_job(job["id"]))["export_text"] == exports
    finally:
        await db.close()


async def test_cross_site_input_and_ledger_guard(repo, caplog):
    from app.parsers.video import collect_video_urls

    key = "xhSame01"
    ph = f"https://www.pornhub.com/view_video.php?viewkey={key}"
    xh = f"https://xhamster.com/videos/{key}"
    assert collect_video_urls([ph, xh, ph, xh]) == ([ph, xh], 0)
    await repo.upsert_video(key, site="pornhub", status="uploaded", title="first", remote_path="r:a")
    original = await repo.get_video(key)
    for batch in (False, True):
        caplog.clear()
        patch = dict(site="xhamster", title="other", video_page_url=xh, status="downloaded", force_status=True)
        if batch:
            await repo.upsert_videos_batch([dict(viewkey=key, **patch)])
        else:
            await repo.upsert_video(key, **patch)
        assert await repo.get_video(key) == original
        assert key in caplog.text and "跨站冲突" in caplog.text


async def test_partial_metadata_cursor_plan_and_paging(repo):
    from app.db.schema import BASELINE_METADATA_FILTER

    await repo.upsert_videos_batch([
        {"viewkey": f"v{i:04}", "site": "pornhub", "status": "baseline" if i % 3 else "uploaded"}
        for i in range(1001)
    ])
    sql = f"""SELECT viewkey, site, title, uploader, target_type, quality, file_size, video_page_url, created_at
        FROM videos WHERE {BASELINE_METADATA_FILTER} AND (created_at, viewkey) > (?, ?)
        ORDER BY created_at, viewkey LIMIT 300"""
    plan = await repo.db.fetch_all("EXPLAIN QUERY PLAN " + sql, ("", ""))
    assert "idx_videos_metadata_cursor" in str(plan)
    assert "TEMP B-TREE FOR ORDER BY" not in str(plan).upper()
    cursor, keys = None, []
    while page := await repo.list_baseline_metadata_candidates(limit=300, after=cursor):
        keys.extend(row["viewkey"] for row in page)
        cursor = (page[-1]["created_at"], page[-1]["viewkey"])
    assert keys == [f"v{i:04}" for i in range(1001) if i % 3]


def test_telemetry_reuses_free_sample_but_admission_is_fresh(tmp_path, monkeypatch):
    from app.engine import disk_scheduler

    clock = [100.0]
    monkeypatch.setattr(disk_scheduler, "time", SimpleNamespace(monotonic=lambda: clock[0]))
    samples, reports = [], []
    free = [10 * GIB]

    def probe(path):
        samples.append(free[0])
        return SimpleNamespace(free=free[0])

    scheduler = AdaptiveDiskScheduler(
        tmp_path, DownloadDiskBudget(tmp_path, GIB), max_downloads=4, max_uploads=2,
        min_free_disk_gb=1, disk_usage_fn=probe, on_status=reports.append, telemetry_ttl=0.5,
    )
    scheduler.emit_status(force=True)
    free[0] = 0
    for i in range(10):
        scheduler.emit_status(force=True)
    assert samples == [10 * GIB] and reports[-1]["free_bytes"] == 10 * GIB
    assert scheduler.compute_waterline()[0] == "red"
    clock[0] += 0.51
    scheduler.emit_status(force=True)
    assert reports[-1]["free_bytes"] == 0
