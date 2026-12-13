"""Regressions for queue, state, and settings boundaries."""

import asyncio
import json
import sqlite3
import threading
from contextlib import asynccontextmanager
from pathlib import Path
from types import SimpleNamespace

import pytest
from fastapi.testclient import TestClient
from pydantic import ValidationError

from app.config import EnvSettings, RuntimeSettings
from app.db.database import Database
from app.db.repo import Repository
from app.engine.disk_scheduler import GIB, MIB, AdaptiveDiskScheduler
from app.engine.events import EventBus
from app.engine.task_manager import TaskManager
from app.main import create_app
from app.parsers.video import VideoDetail
from app.services.downloader import DownloadDiskBudget
from app.services.notifier import send_serverchan


PASSWORD = "test-admin-password"


def app_env(tmp_path, password=PASSWORD):
    return EnvSettings(data_dir=tmp_path, admin_password=password, secret_key="fixture-signing-secret")


@pytest.fixture
async def engine(tmp_path):
    env = app_env(tmp_path)
    db = Database(env.db_path)
    await db.connect()
    repo = Repository(db)
    events = EventBus()
    manager = TaskManager(env, repo, events)
    try:
        yield manager, repo, events
    finally:
        await manager.stop()
        await db.close()


@pytest.fixture
def client(tmp_path):
    with TestClient(create_app(app_env(tmp_path))) as test_client:
        assert test_client.post("/api/auth/login", json={"password": PASSWORD}).status_code == 200
        yield test_client


async def test_job_item_batch_keeps_exact_input_order_across_transactions(engine, monkeypatch):
    _, repo, _ = engine
    job = await repo.create_job("manual_urls", "batch", {})
    other_job = await repo.create_job("manual_urls", "other", {})
    await repo.add_job_items_batch(job["id"], [{"viewkey": "already-present"}])
    await repo.add_job_items_batch(other_job["id"], [{"viewkey": "other"}])
    specs = [
        {"viewkey": f"clip-{i % 100}", "title": f"entry-{i}", "bytes_total": i,
         "site": "xhamster" if i % 2 else "pornhub", "upload_requested": bool(i % 2)}
        for i in range(2503)
    ]
    batches = 0
    original_transaction = repo.db.transaction

    @asynccontextmanager
    async def count_transactions(**kwargs):
        nonlocal batches
        assert kwargs == {"touches_video_meta": False}
        async with original_transaction(**kwargs) as conn:
            batches += 1
            yield conn

    monkeypatch.setattr(repo.db, "transaction", count_transactions)
    rows = await repo.add_job_items_batch(job["id"], specs)
    assert batches == 13
    assert [row["id"] for row in rows] == sorted({row["id"] for row in rows})
    assert all(row["job_id"] == job["id"] for row in rows)
    assert [{key: row[key] for key in spec} for row, spec in zip(rows, specs, strict=True)] == specs


async def test_job_item_batch_can_be_cancelled_after_first_commit(engine, monkeypatch):
    _, repo, _ = engine
    job = await repo.create_job("manual_urls", "batch", {})
    committed = asyncio.Event()
    original_transaction = repo.db.transaction

    @asynccontextmanager
    async def pause_after_commit(**kwargs):
        async with original_transaction(**kwargs) as conn:
            yield conn
        committed.set()
        await asyncio.Future()

    monkeypatch.setattr(repo.db, "transaction", pause_after_commit)
    insert = asyncio.create_task(repo.add_job_items_batch(job["id"], [{"title": str(i)} for i in range(401)]))
    await asyncio.wait_for(committed.wait(), 2)
    insert.cancel()
    with pytest.raises(asyncio.CancelledError):
        await insert
    rows = await repo.db.fetch_all("SELECT title FROM job_items WHERE job_id = ? ORDER BY id", (job["id"],))
    assert [row["title"] for row in rows] == [str(i) for i in range(200)]


async def test_manual_urls_publish_one_batch_change_and_backfill_each_site_uploader_once(engine, monkeypatch):
    manager, repo, events = engine
    urls = [f"https://www.pornhub.com/view_video.php?viewkey=phclip{i}" for i in range(203)]
    params = {"urls": urls, "auto_upload": False}
    job = await repo.create_job("manual_urls", "batch", params)
    queue = events.subscribe()
    backfills = []

    async def backfill(site, uploader, display_name):
        backfills.append((site, uploader, display_name))

    async def pipeline(job_id, item_ids, _settings, _ctx, *, parse_specs, on_detail_parsed, **_kwargs):
        assert [parse_specs[item_id].page_url for item_id in item_ids] == urls
        for page in (urls[0], urls[1], "https://xhamster.com/videos/fixture-xh123"):
            await on_detail_parsed(VideoDetail(
                "clip", "Fixture", page, page, uploader_username="member", uploader_display_name="Member",
            ))
        row = await repo.update_job_item(item_ids[0], status="downloading")
        events.broadcast("item_updated", row)

    monkeypatch.setattr(repo, "update_videos_uploader_display_name", backfill)
    monkeypatch.setattr(manager, "_run_download_upload_pipeline", pipeline)
    await manager._exec_manual_urls(job["id"], params, RuntimeSettings(), SimpleNamespace(cancel_event=asyncio.Event()))
    packets = [queue.get_nowait() for _ in range(queue.qsize())]
    item_packets = [(p["type"], p["data"]) for p in packets if p["type"] in {"job_items_changed", "item_updated"}]
    assert [kind for kind, _ in item_packets] == ["job_items_changed", "item_updated"]
    assert item_packets[0][1] == {"job_id": job["id"]}
    assert item_packets[1][1]["status"] == "downloading"
    assert (await repo.get_job(job["id"]))["total_items"] == 203
    assert backfills == [("pornhub", "member", "Member"), ("xhamster", "member", "Member")]


def test_jobs_overview_and_ws_send_summaries_while_detail_preserves_export(client):
    container = client.app.state.container
    urls = [f"https://www.pornhub.com/view_video.php?viewkey=phclip{i}" for i in range(3000)]
    urls[-1] = "https://xhamster.com/videos/fixture-xh123"
    export_text = "\n".join(urls)

    async def create_job():
        job = await container.repo.create_job("manual_urls", "large", {"urls": urls, "export_only": True})
        await container.repo.update_job(job["id"], status="running", export_text=export_text)
        container.tasks._current_job_id = job["id"]
        queue = container.events.subscribe()
        try:
            full = await container.repo.get_job(job["id"])
            container.events.broadcast("job_updated", full)
            return job["id"], queue.get_nowait()["data"]
        finally:
            container.events.unsubscribe(queue)

    job_id, event_job = client.portal.call(create_job)
    overview = client.get("/api/overview").json()["current_job"]
    listed = client.get("/api/jobs").json()["items"][0]
    assert event_job == overview == listed
    assert listed["params"] == {"url_count": 3000, "url_sites": ["pornhub", "xhamster"], "export_only": True}
    assert listed["has_export_text"] is True
    assert "params_json" not in listed and "export_text" not in listed
    detail = client.get(f"/api/jobs/{job_id}?page=1&page_size=1").json()["job"]
    assert detail == listed
    exported = client.get(f"/api/jobs/{job_id}?page=1&page_size=1&include_export=true").json()["job"]
    assert exported == {**listed, "export_text": export_text}


async def test_job_housekeeping_and_empty_backfill_keep_video_cache_version(engine):
    _, repo, _ = engine
    await repo.upsert_video("fixture", title="Fixture", uploader="member")
    version = repo.db.video_meta_version
    await repo.update_videos_uploader_display_name("pornhub", "unknown", "Unknown")
    assert repo.db.video_meta_version == version
    await repo.update_videos_uploader_display_name("pornhub", "member", "Member")
    assert repo.db.video_meta_version == version + 1
    await repo.update_videos_uploader_display_name("pornhub", "member", "New name")
    assert repo.db.video_meta_version == version + 1
    assert (await repo.get_video("fixture"))["uploader_display_name"] == "Member"
    for i in range(2):
        job = await repo.create_job("manual_urls", f"job {i}", {})
        await repo.update_job(job["id"], status="completed")
    assert await repo.prune_old_jobs(max_finished_jobs=1) == 1
    assert repo.db.video_meta_version == version + 1


def test_rclone_settings_accept_only_valid_tuning_parameters(client):
    flags = '--buffer-size 16Mi --use-mmap false --bwlimit "08:00,5M 20:00,off" --drive-pacer-min-sleep=100ms'
    accepted = client.put("/api/settings", json={"rclone_extra_flags": flags})
    assert accepted.status_code == 200
    assert accepted.json()["settings"]["rclone_extra_flags"] == flags
    for invalid in ("--sftp-ssh=unsupported", "--unknown-option=true", "--buffer-size=soon", "--transfers 2 stray"):
        rejected = client.put("/api/settings", json={"rclone_extra_flags": invalid})
        assert rejected.status_code == 400 and "rclone_extra_flags" in rejected.json()["detail"]
    assert client.get("/api/settings").json()["settings"]["rclone_extra_flags"] == flags


async def test_red_hysteresis_allows_one_unknown_download_without_releasable_work(tmp_path):
    usage = SimpleNamespace(free=2 * GIB)
    budget = DownloadDiskBudget(tmp_path, 2 * GIB)
    scheduler = AdaptiveDiskScheduler(tmp_path, budget, max_downloads=4, max_uploads=2,
                                     min_free_disk_gb=2, disk_usage_fn=lambda _: usage)
    assert scheduler.compute_waterline()[:2] == ("red", 0)
    usage.free += 256 * MIB
    cancel = asyncio.Event()
    assert (await asyncio.wait_for(scheduler.acquire_download_slot(will_upload=True, cancel_event=cancel), 1))[0]
    queued = asyncio.create_task(scheduler.acquire_download_slot(will_upload=True, cancel_event=cancel))
    try:
        await asyncio.sleep(0)
        assert not queued.done()
        assert scheduler.active_downloads == 1
        await scheduler.release_download_slot()
        assert (await asyncio.wait_for(queued, 2))[0]
    finally:
        cancel.set()
        await asyncio.gather(queued, return_exceptions=True)


async def test_cancel_during_read_begin_rolls_back_the_queued_transaction(engine):
    _, repo, _ = engine
    conn = repo.db.read_conn
    loop = asyncio.get_running_loop()
    entered = asyncio.Event()
    release = threading.Event()

    def hold_begin(sql):
        if sql == "BEGIN DEFERRED":
            loop.call_soon_threadsafe(entered.set)
            release.wait(4)

    async def read():
        async with repo.db.read():
            pytest.fail("a cancelled reader entered the read scope")

    await conn.set_trace_callback(hold_begin)
    reading = asyncio.create_task(read())
    try:
        await asyncio.wait_for(entered.wait(), 2)
        reading.cancel()
        await asyncio.sleep(0)
        assert not reading.done()
    finally:
        release.set()
        result, = await asyncio.gather(reading, return_exceptions=True)
        await conn.set_trace_callback(None)
    assert isinstance(result, asyncio.CancelledError)
    assert not conn.in_transaction
    assert (await repo.get_video_stats())["total"] == 0
    await repo.upsert_video("new", status="uploaded")
    assert (await repo.get_video_stats())["total"] == 1


async def test_worker_recovers_from_claim_and_failure_recording_errors(engine, monkeypatch):
    manager, repo, _ = engine
    early = await manager.enqueue_job("check_updates", "temporary claim failure", {})
    failed = await manager.enqueue_job("check_updates", "temporary finish failure", {})
    original_claim, original_finish = repo.claim_queued_job, repo.finish_job
    claim_attempts = finish_attempts = 0

    async def claim(job_id):
        nonlocal claim_attempts
        if job_id == early["id"]:
            claim_attempts += 1
            if claim_attempts == 1:
                raise sqlite3.OperationalError("database is busy")
        return await original_claim(job_id)

    async def finish(job_id, *args, **kwargs):
        nonlocal finish_attempts
        if job_id == failed["id"]:
            finish_attempts += 1
            if finish_attempts == 1:
                raise sqlite3.OperationalError("database is busy")
        return await original_finish(job_id, *args, **kwargs)

    async def execute(job_id, job, cancel_event):
        if job_id == failed["id"]:
            raise RuntimeError("fixture job failure")
        return await manager._commit_job(job_id, "completed", "", cancel_requested=cancel_event.is_set)

    monkeypatch.setattr(repo, "claim_queued_job", claim)
    monkeypatch.setattr(repo, "finish_job", finish)
    monkeypatch.setattr(manager, "_execute_job", execute)
    manager.start()
    await asyncio.wait_for(manager._queue.join(), 5)
    assert manager.worker_healthy and claim_attempts == finish_attempts == 2
    assert (await repo.get_job(early["id"]))["status"] == "completed"
    assert (await repo.get_job(failed["id"]))["status"] == "failed"


def test_health_reports_an_unexpected_worker_exit(client):
    async def stop_only_worker():
        worker = client.app.state.container.tasks._worker_task
        worker.cancel()
        await asyncio.gather(worker, return_exceptions=True)

    assert client.get("/api/health").status_code == 200
    client.portal.call(stop_only_worker)
    assert client.get("/api/health").status_code == 503


def test_docker_reserves_lifespan_shutdown_time():
    root = Path(__file__).resolve().parents[2]
    dockerfile = (root / "backend/Dockerfile").read_text(encoding="utf-8")
    args = json.loads(next(line[4:] for line in dockerfile.splitlines() if line.startswith("CMD ")))
    assert args[args.index("--timeout-graceful-shutdown") + 1] == "25"
    assert "MALLOC_ARENA_MAX=2" in dockerfile
    assert "\nUSER " not in dockerfile


def test_session_survives_restart_until_admin_password_changes(tmp_path):
    with TestClient(create_app(app_env(tmp_path))) as first:
        assert first.post("/api/auth/login", json={"password": PASSWORD}).status_code == 200
        token = first.cookies.get("phdl_session")
    for password, expected in ((PASSWORD, True), ("different-admin-password", False)):
        with TestClient(create_app(app_env(tmp_path, password))) as restarted:
            restarted.cookies.set("phdl_session", token)
            assert restarted.get("/api/auth/me").json()["authenticated"] is expected


def test_serverchan_host_change_needs_a_key_and_only_allows_official_hosts(client):
    assert client.put("/api/settings", json={"serverchan_send_key": "old-key"}).status_code == 200
    for invalid in ("http://sctapi.ftqq.com", "https://example.test", "https://127.0.0.1"):
        assert client.put("/api/settings", json={"serverchan_api_url": invalid}).status_code == 400
    assert client.put("/api/settings", json={"serverchan_api_url": "https://sctapi.ftqq.com/"}).status_code == 200
    assert client.put("/api/settings", json={
        "serverchan_api_url": "https://team.push.ft07.com", "serverchan_send_key": "********",
    }).status_code == 400
    assert client.put("/api/settings", json={
        "serverchan_api_url": "https://team.push.ft07.com", "serverchan_send_key": "confirmed-key",
    }).status_code == 200


async def test_serverchan_legacy_disallowed_endpoint_fails_before_network(monkeypatch):
    def fail_connect(*args, **kwargs):
        pytest.fail("legacy endpoint must be checked before opening a session")

    monkeypatch.setattr("app.services.notifier.aiohttp.ClientSession", fail_connect)
    cfg = RuntimeSettings(serverchan_send_key="fixture-key", serverchan_api_url="https://example.test")
    ok, message = await send_serverchan("fixture", "fixture", cfg, force=True)
    assert not ok and "官方" in message


@pytest.mark.parametrize("delete_local", [False, True])
def test_history_delete_skips_active_downloads_uploads_and_handoffs(client, delete_local):
    async def seed():
        container = client.app.state.container
        repo = container.repo
        job = await repo.create_job("manual_urls", "fixture", {})
        await repo.claim_queued_job(job["id"])
        for key, status in (("active1", "downloading"), ("active2", "uploading"),
                            ("active3", "downloaded"), ("idle", None)):
            path = container.env.downloads_dir / f"{key}.mp4"
            path.write_bytes(b"fixture")
            await repo.upsert_video(key, status="downloaded", local_path=str(path))
            if status:
                await repo.add_job_item(job["id"], viewkey=key, title=key, uploader="fixture", target_type="model",
                                        page_url="", status=status, upload_requested=True, local_path=str(path))
        return container.env.downloads_dir

    downloads = client.portal.call(seed)
    assert client.delete("/api/videos/active1", params={"delete_local_file": delete_local}).status_code == 409
    result = client.post("/api/videos/batch-delete", json={
        "viewkeys": ["active1", "active2", "active3", "idle"], "delete_local_files": delete_local,
    }).json()
    assert result["deleted_viewkeys"] == ["idle"]
    assert result["skipped_viewkeys"] == ["active1", "active2", "active3"]
    assert all((downloads / f"active{i}.mp4").is_file() for i in range(1, 4))
    assert (downloads / "idle.mp4").is_file() == (not delete_local)


@pytest.mark.parametrize("before_finalization", [False, True])
async def test_cancel_acknowledgement_agrees_with_non_baseline_terminal_commit(engine, monkeypatch, before_finalization):
    manager, repo, _ = engine
    job = await manager.enqueue_job("check_updates", "fixture", {})
    entered, release = asyncio.Event(), asyncio.Event()
    method = "finish_job" if before_finalization else "_finish_job"
    original_finish = getattr(repo, method)

    async def pause_commit(*args, **kwargs):
        entered.set()
        await release.wait()
        return await original_finish(*args, **kwargs)

    monkeypatch.setattr(repo, method, pause_commit)
    running = asyncio.create_task(manager._run_job(job["id"]))
    try:
        await asyncio.wait_for(entered.wait(), 2)
        assert await manager.cancel_job(job["id"]) is before_finalization
    finally:
        release.set()
        await asyncio.wait_for(running, 2)
    assert (await repo.get_job(job["id"]))["status"] == ("cancelled" if before_finalization else "completed")


async def test_schedule_settings_are_validated_after_merging_under_the_write_lock(engine):
    _, repo, _ = engine
    await repo.patch_settings({"schedule_enabled": False, "schedule_time": "4:00"})
    results = await asyncio.gather(repo.patch_settings({"schedule_enabled": True}),
                                   repo.patch_settings({"schedule_time": ""}), return_exceptions=True)
    assert sum(isinstance(v, ValidationError) for v in results) == 1
    persisted = await repo.get_settings()
    assert (persisted.schedule_enabled, persisted.schedule_time) in {(True, "04:00"), (False, "")}


@pytest.mark.parametrize("include_meta", [False, True])
@pytest.mark.parametrize("uploader", ["", "fixture"])
def test_history_api_returns_the_actual_last_page(client, include_meta, uploader):
    repo = client.app.state.container.repo

    async def seed():
        for key in ("first", "last", "middle"):
            await repo.upsert_video(key, uploader="fixture")

    client.portal.call(seed)
    result = client.get("/api/videos", params={
        "uploader": uploader, "page": 999, "page_size": 2, "include_meta": include_meta,
    }).json()
    assert result["page"] == 2 and result["total"] == 3
    assert [item["viewkey"] for item in result["items"]] == ["first"]


@pytest.mark.parametrize("write_name", ["create_job", "create_scheduled_job", "requeue_job_in_place"])
@pytest.mark.parametrize("cancel_writer", [True, False])
async def test_queue_registration_survives_cancellation_after_commit(engine, monkeypatch, write_name, cancel_writer):
    manager, repo, _ = engine
    original = getattr(repo, write_name)
    committed, release = asyncio.Event(), asyncio.Event()
    runs = []

    async def write(*args, **kwargs):
        job = await original(*args, **kwargs)
        committed.set()
        if cancel_writer:
            raise asyncio.CancelledError
        await release.wait()
        return job

    async def execute(job_id, job, cancel_event):
        runs.append(job_id)
        return await manager._commit_job(job_id, "completed", "")

    monkeypatch.setattr(manager, "_execute_job", execute)
    monkeypatch.setattr(repo, write_name, write)
    if write_name == "requeue_job_in_place":
        old = await repo.create_job("manual_urls", "old", {"urls": []})
        await repo.update_job(old["id"], status="failed")
        op = manager.resume_job_in_place(old["id"])
    elif write_name == "create_job":
        op = manager.enqueue_job("manual_urls", "test", {})
    else:
        op = manager.enqueue_scheduled_job("2026-12-13")
    manager.start()
    request = asyncio.create_task(op)
    await asyncio.wait_for(committed.wait(), 2)
    if not cancel_writer:
        request.cancel()
        await asyncio.sleep(0)
        release.set()
    with pytest.raises(asyncio.CancelledError):
        await request
    await asyncio.wait_for(manager._queue.join(), 3)
    assert runs == [1] and manager.queued_count == 0
    assert (await repo.get_job(1))["status"] == "completed"


def test_worker_supervisor_recovers_after_retry_exhaustion(client, monkeypatch):
    container = client.app.state.container
    manager, repo = container.tasks, container.repo
    original_get, original_claim = repo.get_job, repo.claim_queued_job
    recover = repo.recover_interrupted_jobs
    degraded = threading.Event()
    resume = threading.Event()
    attempts, processed = [], []

    async def claim(jid):
        if not resume.is_set():
            raise sqlite3.OperationalError("offline")
        return await original_claim(jid)

    async def get(jid, **kwargs):
        if not resume.is_set():
            attempts.append(jid)
            raise sqlite3.OperationalError("offline")
        return await original_get(jid, **kwargs)

    async def probe():
        if not resume.is_set():
            attempts.append("probe")
            degraded.set()
            raise sqlite3.OperationalError("offline")
        return await recover()

    async def execute(jid, job, cancel_event):
        processed.append(jid)
        return await manager._commit_job(jid, "completed", "")

    async def start():
        # Pause the live consumer while seeding two durable IDs.
        async with manager._queue_lock:
            for label in ("one", "two"):
                job = await repo.create_job("check_updates", label, {})
                manager._enqueue(job["id"])
            monkeypatch.setattr(repo, "get_job", get)
            monkeypatch.setattr(repo, "claim_queued_job", claim)
            monkeypatch.setattr(repo, "recover_interrupted_jobs", probe)
            monkeypatch.setattr(manager, "_execute_job", execute)

    client.portal.call(start)
    assert degraded.wait(15) and len(attempts) > 10
    assert client.get("/api/health").status_code == 503
    resume.set()

    async def wait_until_finished():
        async with asyncio.timeout(6):
            while not manager.worker_healthy or len(processed) < 2:
                await asyncio.sleep(0.02)
            await manager._queue.join()

    client.portal.call(wait_until_finished)
    assert client.get("/api/health").status_code == 200
    assert sorted(processed) == [1, 2]
    client.portal.call(manager.stop)
    assert manager._worker_task is None


@pytest.mark.parametrize("case", ["first", "second", "timeout", "end", "empty-profile", "limit", "xh-partial", "xh-empty-dict", "xh-empty-redirect", "xh-logged-out"])
def test_subscriptions_completeness_and_errors(client, monkeypatch, case):
    from app.parsers.http_session import PowFetchResult, TaskHttpContext

    async def fetch(ctx, url, **kwargs):
        if case.startswith("xh-"):
            if case == "xh-logged-out":
                if url.endswith("/users"):
                    return PowFetchResult("", "https://xhamster.com/login?source=minorSecureRoutes", 200, 0, False), None
                payload = {"subscriptionsEmptyStateComponent": {"isAuth": False, "isContentEmpty": True}}
                return PowFetchResult("<script>window.initials=" + json.dumps(payload) + ";</script>", "https://xhamster.com/my/subscriptions", 200, 0, False), None
            if case == "xh-partial" and url.endswith("/channels"):
                return None, "timeout"
            if case == "xh-empty-redirect" and url.endswith("/channels"):
                payload = {"userId": 123, "subscriptionsEmptyStateComponent": {"isAuth": True, "isContentEmpty": True}}
                return PowFetchResult("<script>window.initials=" + json.dumps(payload) + ";</script>", "https://xhamster.com/my/subscriptions", 200, 0, False), None
            if url.endswith("/channels"):
                payload = {"layoutPage": {"channels": {}}}
            elif url.endswith("/users"):
                payload = {"subscriptionsUsersCollection": {} if case == "xh-empty-dict" else []}
            else:
                payload = {
                    "layoutPage": {"pornstars": [{
                        "pageURL": "https://xhamster.com/creators/alice",
                        "subscriptionModel": {"subscribed": True}, "name": "Alice",
                    }]},
                }
            return PowFetchResult("<script>window.initials=" + json.dumps(payload) + ";</script>", url, 200, 0, False), None
        number = int(url.split("page=")[-1])
        if case == "timeout" and number == 2:
            raise TimeoutError
        if case == "first" or (case == "second" and number == 2):
            return None, "timeout"
        if case == "empty-profile" and number == 2:
            html = '<div id="profileContent"><div class="noSubscriptions">None</div></div>'
        elif number == 2 and case == "end":
            html = '<ul id="moreData"></ul>'
        else:
            html = f'<ul id="moreData"><li><div class="user-flag"><a class="userLink" href="/model/u{number}">A</a></div></li></ul>'
        return PowFetchResult(html, url, 200, 0, False), None

    monkeypatch.setattr(TaskHttpContext, "fetch_with_pow", fetch)
    client.put("/api/settings", json={"ph_cookie": "sess=x", "ph_logged_in_username": "owner", "xh_cookie": "sess=x"})
    response = client.get("/api/subscriptions", params={"site": "xhamster" if case.startswith("xh-") else "pornhub"})
    if case in ("first", "xh-logged-out"):
        assert response.status_code == 502
        return
    assert response.status_code == 200
    body = response.json()
    assert len(body["subscriptions"]) == (50 if case == "limit" else 1)
    expected_complete = case in ("end", "empty-profile", "xh-empty-dict", "xh-empty-redirect")
    assert body["complete"] == expected_complete
    assert bool(body["warning"]) == (not expected_complete)


def test_manual_targets_broadcast_once_and_log_clear_carries_watermark(client):
    events = client.app.state.container.events
    queues = [events.subscribe(), events.subscribe()]

    def packets():
        for q in queues:
            batch = []
            while not q.empty():
                batch.append(q.get_nowait())
                q.task_done()
            yield batch

    try:
        payload = {"username": "alice", "target_type": "model"}
        created = client.post("/api/targets", json=payload)
        assert created.status_code == 200
        jid = created.json()["target"]["id"]
        actions = (
            lambda: created,
            lambda: client.post("/api/targets/batch", json={"items": [
                {**payload, "username": "bob"}, {**payload, "username": "charlie"},
            ]}),
            lambda: client.patch(f"/api/targets/{jid}", json={"enabled": False}),
            lambda: client.patch(f"/api/targets/{jid}", json={"display_name": "Changed"}),
            lambda: client.delete(f"/api/targets/{jid}"),
        )
        for action in actions:
            assert action().status_code == 200
            for batch in packets():
                assert sum(p["type"] == "targets_changed" for p in batch) == 1
                if action == actions[-1]:
                    assert any(p["type"] == "history_changed" for p in batch)
        events.emit_log("INFO", "before")
        last = events.recent_logs(1)[0]
        result = client.delete("/api/settings/logs").json()
        events.emit_log("INFO", "after")
        for batch in packets():
            clear, = [p["data"] for p in batch if p["type"] == "logs_cleared"]
            assert clear == {"boot_id": last["boot_id"], "through_id": last["id"]}
            assert result == {"cleared": True, **clear}
            assert batch[-1]["data"]["id"] > clear["through_id"]
    finally:
        for q in queues:
            events.unsubscribe(q)
