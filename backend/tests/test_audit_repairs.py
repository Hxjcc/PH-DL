"""Regressions for queue, state, and settings boundaries."""

import asyncio
import json
import sqlite3
import threading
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
