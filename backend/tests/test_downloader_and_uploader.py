"""Tests for range validation, content integrity, and verified uploads."""

from __future__ import annotations

import asyncio
import hashlib
import json
import sys
import time
from pathlib import Path
from typing import Any, Dict, List

import aiohttp
import pytest

from app.config import RuntimeSettings, SelectorSettings
from app.parsers.http_session import TaskHttpContext
from app.parsers.video import VideoDetail
from app.services import downloader, uploader
from app.services.filename import is_valid_video_file, video_filename_base
from tests.media_fixtures import mp4_payload

VALID_MP4 = mp4_payload()


def test_rclone_budget_accounts_for_effective_backend_flags_and_remote_options(monkeypatch):
    mib = 1024 * 1024
    settings = RuntimeSettings(rclone_remote="fixture", rclone_extra_flags="--s3-chunk-size 32Mi --transfers=6")
    opts = uploader.build_rclone_copy_opts(settings, remote_type="s3")
    cmd = ["rclone", "copy", "source", "fixture:dest", *opts]
    monkeypatch.setenv("RCLONE_CONFIG_FIXTURE_UPLOAD_CONCURRENCY", "7")
    assert uploader._copy_budget_request(cmd, "s3", {"upload_concurrency": "5"}, 10, 100 * mib) == (6, 224 * mib)
    assert uploader._copy_budget_request(cmd, "s3", {}, 2, 400_000 * mib) == (2, 280 * mib)
    assert uploader._copy_budget_request([*cmd, "--s3-upload-concurrency=3"], "s3", {}, 10, 100 * mib) == (6, 96 * mib)


async def test_batch_copy_and_renamed_copyto_share_upload_capacity(tmp_path, monkeypatch):
    settings = RuntimeSettings(
        rclone_transfers=4, rclone_pikpak_chunk_size="32Mi", rclone_pikpak_upload_concurrency=4, min_file_size_bytes=64,
    )
    cache = uploader.UploadSessionCache(budget=uploader.UploadBudget(4))
    copies = asyncio.Event()
    renames = asyncio.Event()
    release_copies = asyncio.Event()
    release_renames = asyncio.Event()
    active_files = peak_files = 0

    async def remote_type(*_args, **_kwargs):
        return "pikpak"

    async def run(cmd, **_kwargs):
        nonlocal active_files, peak_files
        if cmd[1] == "mkdir":
            return 0, "", ""
        if cmd[1] == "copy":
            assert cmd[-1] == "--transfers=2"
            files, started, release = 2, copies, release_copies
        else:
            assert cmd[1] == "copyto"
            files, started, release = 1, renames, release_renames
        active_files += files
        peak_files = max(peak_files, active_files)
        started.set()
        try:
            await release.wait()
        finally:
            active_files -= files
        return 0, "", ""

    async def verify(*_args, **_kwargs):
        return uploader._RemoteVerification(True)

    def batch(prefix):
        paths = {f"{prefix}{i}": tmp_path / f"{prefix}{i}.mp4" for i in range(3)}
        for path in paths.values():
            path.write_bytes(VALID_MP4)
        return paths

    monkeypatch.setattr(uploader, "detect_remote_type", remote_type)
    monkeypatch.setattr(uploader, "_run_cmd", run)
    monkeypatch.setattr(uploader, "_verify_remote_file_detailed", verify)
    copy_files, rename_files = batch("copy"), batch("rename")
    copy = asyncio.create_task(uploader.upload_file_batch(tmp_path, "fixture", copy_files, settings, session_cache=cache))
    rename = None
    try:
        await asyncio.wait_for(copies.wait(), 2)
        rename = asyncio.create_task(uploader.upload_file_batch(
            tmp_path, "fixture", rename_files, settings, session_cache=cache,
            remote_names_by_viewkey={key: f"different-{key}.mp4" for key in rename_files},
        ))
        with pytest.raises(TimeoutError):
            await asyncio.wait_for(renames.wait(), 0.1)
        release_copies.set()
        await asyncio.wait_for(renames.wait(), 2)
        release_renames.set()
        copied, renamed = await asyncio.wait_for(asyncio.gather(copy, rename), 2)
        assert copied.uploaded_viewkeys == list(copy_files)
        assert renamed.uploaded_viewkeys == list(rename_files)
        assert peak_files == 2
    finally:
        tasks = [task for task in (copy, rename) if task is not None]
        for task in tasks:
            if not task.done():
                task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)


async def test_upload_budget_cancels_waiters_and_runs_oversized_uploads_alone():
    budget = uploader.UploadBudget(2, max_bytes=128)
    stop = asyncio.Event()
    waiting = asyncio.Event()

    async def wait_for_large_file():
        waiting.set()
        async with budget.reserve(2, 512, stop):
            pytest.fail("oversized transfer must wait for the existing transfer to release its memory")

    async with budget.reserve(1, 32, None) as count:
        assert count == 1
        large = asyncio.create_task(wait_for_large_file())
        await waiting.wait()
        assert not large.done()
        stop.set()
        with pytest.raises(uploader.StopRequested):
            await asyncio.wait_for(large, 1)

    async with asyncio.timeout(1), budget.reserve(2, 512, None) as count:
        assert count == 1
    async with asyncio.timeout(1), budget.reserve(2, 32, None) as count:
        assert count == 2


def test_transient_rclone_user_rate_limit_does_not_trigger_failover():
    rate_limit = "googleapi: Error 403: User rate limit exceeded., userRateLimitExceeded"
    assert uploader.summarize_rclone_error([rate_limit], rc=1, remote_type="drive") == (rate_limit, "")
    message, cooldown = uploader.summarize_rclone_error([rate_limit, "Fatal error received"], rc=1, remote_type="drive")
    assert "750GB" in message and cooldown == message


@pytest.mark.parametrize("mode", ["match", "mismatch", "oversized"])
async def test_renamed_remote_verification_hashes_cat_stdout_without_a_temp_file(tmp_path, monkeypatch, mode):
    path = tmp_path / "clip.mp4"
    path.write_bytes(VALID_MP4)
    stop = asyncio.Event()

    async def run(cmd, **kwargs):
        assert kwargs["cancel_event"] is stop
        if cmd[1] == "lsjson":
            return 0, json.dumps({"IsDir": False, "Size": len(VALID_MP4)}), ""
        assert cmd[1:3] == ["cat", "cloud:videos/2026-01-01_clip.mp4"]
        content = VALID_MP4 if mode == "match" else (VALID_MP4 + b"extra" if mode == "oversized" else mp4_payload(b"z"))
        for offset in range(0, len(content), 13):
            kwargs["on_stdout_chunk"](content[offset:offset + 13])
        return 0, "", ""

    def no_temp(*args, **kwargs):
        pytest.fail("renamed verification should stream without a temporary file")

    monkeypatch.setattr(uploader, "_run_cmd", run)
    monkeypatch.setattr(uploader.tempfile, "TemporaryDirectory", no_temp)
    snapshot = uploader.file_snapshot(path)
    assert snapshot is not None
    result = await uploader._verify_remote_file_detailed(
        "rclone", "cloud:videos", tmp_path, path, path.name, snapshot,
        RuntimeSettings(min_file_size_bytes=64, rclone_verify_download=True),
        remote_relative="2026-01-01_clip.mp4", cancel_event=stop,
    )
    assert result.ok == (mode == "match")
    if mode == "oversized":
        assert "超过预期大小" in result.reason


async def test_rclone_streaming_stdout_has_no_capture_limit_and_can_be_cancelled():
    size = 9 * 1024 * 1024
    digest = hashlib.sha256()
    rc, output, error = await uploader._run_cmd(
        [sys.executable, "-c", f"import sys; sys.stdout.buffer.write(b'x' * {size})"],
        timeout=10, on_stdout_chunk=digest.update,
    )
    assert (rc, output, error) == (0, "", "")
    assert digest.digest() == hashlib.sha256(b"x" * size).digest()

    stop = asyncio.Event()
    long_command = [sys.executable, "-c", "import sys,time; sys.stdout.write('x'); sys.stdout.flush(); time.sleep(30)"]
    rc, _, _ = await asyncio.wait_for(uploader._run_cmd(
        long_command, timeout=10, cancel_event=stop, on_stdout_chunk=lambda _: stop.set(),
    ), 5)
    assert rc == 130
    rc, _, _ = await asyncio.wait_for(uploader._run_cmd(long_command, timeout=0.5, on_stdout_chunk=lambda _: None), 5)
    assert rc == 124


@pytest.mark.parametrize("flag", ["--buffer-size=32Mi", "--buffer-size 32Mi"])
def test_rclone_copy_memory_flags_allow_user_overrides(flag):
    defaults = uploader.build_rclone_copy_opts(RuntimeSettings())
    assert "--buffer-size=8Mi" in defaults and "--use-mmap" in defaults
    custom = uploader.build_rclone_copy_opts(RuntimeSettings(rclone_extra_flags=f"{flag} --use-mmap=false"))
    assert all(token in custom for token in flag.split())
    assert "--use-mmap=false" in custom
    assert "--buffer-size=8Mi" not in custom and "--use-mmap" not in custom


async def test_rclone_subprocess_respects_existing_go_limits(monkeypatch):
    cmd = [sys.executable, "-c", "import os; print(os.environ['GOGC'], os.environ['GOMEMLIMIT'])"]
    monkeypatch.delenv("GOGC", raising=False)
    monkeypatch.delenv("GOMEMLIMIT", raising=False)
    default_rc, default_limits, _ = await uploader._run_cmd(cmd)
    assert default_rc == 0 and default_limits.strip() == "50 256MiB"
    monkeypatch.setenv("GOGC", "75")
    monkeypatch.setenv("GOMEMLIMIT", "512MiB")
    override_rc, override_limits, _ = await uploader._run_cmd(cmd)
    assert override_rc == 0 and override_limits.strip() == "75 512MiB"


class _FakeContent:
    def __init__(self, chunks: List[bytes]):
        self._chunks = chunks

    def iter_chunked(self, _size: int):
        async def _gen():
            for c in self._chunks:
                yield c
        return _gen()


class _FakeResponse:
    def __init__(self, status: int, headers: Dict[str, str], chunks: List[bytes]):
        self.status = status
        self.headers = headers
        self.content = _FakeContent(chunks)

    def raise_for_status(self) -> None:
        if self.status >= 400:
            raise aiohttp.ClientResponseError(
                request_info=None,
                history=(),
                status=self.status,
                message="error",
                headers=None,
            )


class _FakeCtxMgr:
    def __init__(self, resp: _FakeResponse):
        self._resp = resp

    async def __aenter__(self):
        return self._resp

    async def __aexit__(self, *args):
        return False


class _FakeSession:
    def __init__(self, responses: List[_FakeResponse]):
        self._responses = list(responses)
        self.recorded_calls: List[tuple[str, Dict[str, Any]]] = []

    def get(self, url: str, **kwargs):
        self.recorded_calls.append((url, kwargs))
        return _FakeCtxMgr(self._responses.pop(0))


def test_video_file_integrity_validation(tmp_path: Path):
    good = tmp_path / "good.mp4"
    good.write_bytes(VALID_MP4)
    assert is_valid_video_file(good, min_size_bytes=64) is True

    bad_magic = tmp_path / "bad.mp4"
    bad_magic.write_bytes(b"<html>not an mp4 file at all</html>" * 10)
    assert is_valid_video_file(bad_magic, min_size_bytes=64) is False

    # Critical regression: .mp4.tmp files MUST still run MP4 ftyp header check!
    good_tmp = tmp_path / "good.mp4.tmp"
    good_tmp.write_bytes(VALID_MP4)
    assert is_valid_video_file(good_tmp, min_size_bytes=64) is True

    bad_tmp = tmp_path / "bad.mp4.tmp"
    bad_tmp.write_bytes(b"<html>error page disguised as mp4 temp</html>" * 20)
    assert is_valid_video_file(bad_tmp, min_size_bytes=64) is False
    truncated = tmp_path / "truncated.mp4"
    truncated.write_bytes(VALID_MP4[:-32])
    assert not is_valid_video_file(truncated, min_size_bytes=64)


async def test_downloader_rejects_html_error_body_written_to_mp4_tmp(tmp_path: Path):
    dl_dir = tmp_path / "dl"
    tmp_dir = tmp_path / "tmp"
    html_error = b"<html><body>502 Bad Gateway</body></html>" * 20

    session = _FakeSession(
        [
            _FakeResponse(
                status=200,
                headers={"Content-Length": str(len(html_error))},
                chunks=[html_error],
            )
        ]
    )
    ctx = TaskHttpContext(cookie_str="sess=ok")
    outcome = await downloader.download_mp4_with_resume(
        session=session,  # type: ignore[arg-type]
        parse_ctx=ctx,
        selectors=SelectorSettings(),
        viewkey="vkhtml1",
        title="HTML Error Video",
        download_url="https://cdn.example/video.mp4",
        page_url="https://www.pornhub.com/view_video.php?viewkey=vkhtml1",
        referer_url="https://www.pornhub.com/view_video.php?viewkey=vkhtml1",
        quality="1080p",
        download_dir=dl_dir,
        temp_dir=tmp_dir,
        max_attempts=1,
        min_file_size_bytes=64,
    )
    assert outcome.success is False
    assert "校验" in outcome.error
    assert not (dl_dir / f"{video_filename_base('HTML Error Video', 'vkhtml1')}.mp4").exists()


async def test_downloader_sends_true_range_header_on_resume(tmp_path: Path):
    dl_dir = tmp_path / "dl"
    tmp_dir = tmp_path / "tmp"
    tmp_dir.mkdir(parents=True)

    title = "Resume Test"
    viewkey = "vkresume1"
    partial_path = tmp_dir / f"{video_filename_base(title, viewkey)}.mp4.tmp"
    first_part = VALID_MP4[:64]
    rest_part = VALID_MP4[64:]
    session = _FakeSession(
        [
            _FakeResponse(
                status=200,
                headers={"Content-Length": str(len(VALID_MP4)), "ETag": '"fixture-v1"'},
                chunks=[first_part],
            ),
            _FakeResponse(
                status=206,
                headers={"Content-Range": f"bytes 64-{len(VALID_MP4) - 1}/{len(VALID_MP4)}", "ETag": '"fixture-v1"'},
                chunks=[rest_part],
            )
        ]
    )
    ctx = TaskHttpContext(cookie_str="sess=ok")
    progress_ticks = []

    outcome = await downloader.download_mp4_with_resume(
        session=session,  # type: ignore[arg-type]
        parse_ctx=ctx,
        selectors=SelectorSettings(),
        viewkey=viewkey,
        title=title,
        download_url="https://cdn.example/video.mp4",
        page_url="https://www.pornhub.com/view_video.php?viewkey=vkresume1",
        referer_url="https://www.pornhub.com/view_video.php?viewkey=vkresume1",
        quality="1080p",
        download_dir=dl_dir,
        temp_dir=tmp_dir,
        cookie_str="sess=ok",
        max_attempts=2,
        retry_delay_base=0,
        min_file_size_bytes=64,
        on_progress=lambda d, t, s: progress_ticks.append((d, t, s)),
    )

    assert outcome.success is True
    assert outcome.local_path is not None
    assert outcome.local_path.read_bytes() == VALID_MP4
    assert not partial_path.exists()
    # Critical regression assertion: Range header MUST actually be passed per request!
    assert len(session.recorded_calls) == 2
    assert "Range" not in session.recorded_calls[0][1]["headers"]
    sent_headers = session.recorded_calls[1][1]["headers"]
    assert sent_headers["Range"] == "bytes=64-"
    assert sent_headers["If-Range"] == '"fixture-v1"'
    assert sent_headers["Cookie"] == "sess=ok"
    assert len(progress_ticks) >= 1


async def test_downloader_refreshes_expired_403_link_and_applies_new_referer(tmp_path: Path, monkeypatch):
    dl_dir = tmp_path / "dl"
    tmp_dir = tmp_path / "tmp"

    session = _FakeSession(
        [
            _FakeResponse(status=403, headers={}, chunks=[]),
            _FakeResponse(
                status=200,
                headers={"Content-Length": str(len(VALID_MP4))},
                chunks=[VALID_MP4],
            ),
        ]
    )
    ctx = TaskHttpContext(cookie_str="sess=ok")

    async def fake_fetch_single(*args, **kwargs):
        return VideoDetail(
            viewkey="vk403",
            title="Expired Link Video",
            page_url="https://www.pornhub.com/view_video.php?viewkey=vk403",
            referer_url="https://www.pornhub.com/refreshed-referer",
            download_url="https://cdn.example/fresh.mp4",
            quality="1080p",
        )

    monkeypatch.setattr(downloader, "fetch_single_video_detail", fake_fetch_single)

    outcome = await downloader.download_mp4_with_resume(
        session=session,  # type: ignore[arg-type]
        parse_ctx=ctx,
        selectors=SelectorSettings(),
        viewkey="vk403",
        title="Expired Link Video",
        download_url="https://cdn.example/expired.mp4",
        page_url="https://www.pornhub.com/view_video.php?viewkey=vk403",
        referer_url="https://www.pornhub.com/old-referer",
        quality="1080p",
        download_dir=dl_dir,
        temp_dir=tmp_dir,
        retry_delay_base=0.0,
        retry_delay_max=0.0,
        min_file_size_bytes=64,
    )

    assert outcome.success is True
    assert session.recorded_calls[0][0] == "https://cdn.example/expired.mp4"
    assert session.recorded_calls[1][0] == "https://cdn.example/fresh.mp4"
    assert session.recorded_calls[1][1]["headers"]["Referer"] == "https://www.pornhub.com/refreshed-referer"


async def test_uploader_copies_and_verifies_without_downloading_by_default(tmp_path: Path, monkeypatch):
    dl_dir = tmp_path / "alice"
    dl_dir.mkdir()
    f1 = dl_dir / "Video One [vk1].mp4"
    f2 = dl_dir / "Video Two [vk2].mp4"
    f3 = dl_dir / "Video Three [vk3].mp4"
    f4 = dl_dir / "Video Four [vk4].mp4"
    f5 = dl_dir / "Video Five [vk5].mp4"
    f6 = dl_dir / "Video Six [vk6].mp4"
    for f in (f1, f2, f3, f4, f5, f6):
        f.write_bytes(VALID_MP4)

    cmds_seen = []
    run_options = []

    async def fake_run_cmd(cmd: List[str], **kwargs):
        cmds_seen.append(cmd)
        run_options.append(kwargs)
        action = cmd[1]
        if action == "listremotes":
            return 0, "pikpak:              pikpak\ngdrive:              drive\n", ""
        if action == "mkdir":
            return 0, "", ""
        if action == "copy":
            kwargs["on_stderr_line"](json.dumps({"level": "info", "msg": "Copied (new)", "object": f2.name}))
            return 0, "", ""
        if action == "lsjson":
            target = cmd[5]
            meta = {"Size": len(VALID_MP4), "IsDir": False}
            if "vk1" in target:
                meta["Hashes"] = {"md5": hashlib.md5(VALID_MP4).hexdigest()}
            elif "vk3" in target:
                meta.update(Name=f3.name, Size=-1)
            elif "vk4" in target:
                meta["Size"] = 12
            elif "vk5" in target:
                meta["Hashes"] = {"md5": hashlib.md5(mp4_payload(b"b")).hexdigest()}
            elif "vk6" in target:
                return 1, "", "object not found"
            return 0, json.dumps(meta), ""
        if action == "check":
            raise AssertionError("Default verification must not re-download files via rclone check --download")
        return 1, "", "not found"

    monkeypatch.setattr(uploader, "_run_cmd", fake_run_cmd)
    settings = RuntimeSettings(
        rclone_remote="pikpak",
        rclone_remote_base_dir="Pornhub",
        min_file_size_bytes=64,
    )

    res = await uploader.upload_file_batch(
        download_dir=dl_dir,
        uploader_folder="alice",
        files_by_viewkey={"vk1": f1, "vk2": f2, "vk3": f3, "vk4": f4, "vk5": f5, "vk6": f6},
        settings=settings,
    )

    # vk1 (matching md5) and vk2 (exact Size, empty hash like PikPak) both verify without --download.
    # vk3 (Size=-1), vk4 (Size mismatch), vk5 (md5 mismatch), vk6 (lsjson missing) all fail safely.
    assert set(res.uploaded_viewkeys) == {"vk1", "vk2"}
    assert set(res.failed_viewkeys) == {"vk3", "vk4", "vk5", "vk6"}
    assert set(res.verified_sources) == {"vk1", "vk2"}
    assert all(path.read_bytes() == VALID_MP4 for path in (f1, f2, f3, f4, f5, f6))

    mkdir_cmd = next(c for c in cmds_seen if c[1] == "mkdir")
    copy_cmd = next(c for c in cmds_seen if c[1] == "copy")
    assert "--transfers=1" not in mkdir_cmd
    assert "--size-only" in copy_cmd
    assert "--ignore-times" not in copy_cmd
    assert "--ignore-checksum" in copy_cmd
    assert "--ignore-size" not in copy_cmd
    assert "--pikpak-upload-concurrency=4" in copy_cmd
    copy_index = cmds_seen.index(copy_cmd)
    assert run_options[copy_index]["timeout"] == settings.rclone_timeout_seconds
    assert run_options[copy_index]["cancel_event"] is None

    # Non-PikPak remote (Google Drive) should receive GD flags and NOT PikPak flags
    gd_settings = RuntimeSettings(rclone_remote="gd", rclone_remote_base_dir="Pornhub")
    gd_opts = uploader.build_rclone_copy_opts(gd_settings, remote_type="drive")
    assert not any(o.startswith("--pikpak-") for o in gd_opts)
    assert "--drive-chunk-size=64Mi" in gd_opts
    assert "--drive-stop-on-upload-limit" in gd_opts

    gd_no_stop = RuntimeSettings(
        rclone_remote="gd",
        rclone_drive_chunk_size="128Mi",
        rclone_drive_stop_on_upload_limit=False,
    )
    gd_no_stop_opts = uploader.build_rclone_copy_opts(gd_no_stop, remote_type="drive")
    assert "--drive-chunk-size=128Mi" in gd_no_stop_opts
    assert "--drive-stop-on-upload-limit" not in gd_no_stop_opts
    assert not any(o.startswith("--drive-") for o in copy_cmd)

    # Safe extra flags support arbitrary future backends while blocking unsafe flags
    extra_parsed = uploader.parse_safe_rclone_extra_flags(
        "--s3-chunk-size=32Mi --onedrive-chunk-size 60M --config=/etc/shadow --password-command echo positional"
    )
    assert extra_parsed == ["--s3-chunk-size=32Mi", "--onedrive-chunk-size", "60M"]
    s3_settings = RuntimeSettings(rclone_remote="r2", rclone_extra_flags="--s3-chunk-size=32Mi --dry-run")
    s3_opts = uploader.build_rclone_copy_opts(s3_settings, remote_type="s3")
    assert "--s3-chunk-size=32Mi" in s3_opts
    assert "--dry-run" not in s3_opts

    remotes = await uploader.list_rclone_remotes(settings)
    assert remotes == [{"name": "pikpak", "type": "pikpak"}, {"name": "gdrive", "type": "drive"}]


async def test_uploader_strict_download_verify_opt_in(tmp_path: Path, monkeypatch):
    dl_dir = tmp_path / "alice"
    dl_dir.mkdir()
    f_ok = dl_dir / "Match [vkok].mp4"
    f_bad = dl_dir / "Mismatch [vkbad].mp4"
    f_ok.write_bytes(VALID_MP4)
    f_bad.write_bytes(VALID_MP4)

    check_calls = []

    async def fake_run_cmd(cmd: List[str], **kwargs):
        action = cmd[1]
        if action == "listremotes":
            return 0, "pikpak: pikpak\n", ""
        if action in {"mkdir", "copy"}:
            return 0, "", ""
        if action == "lsjson":
            return 0, json.dumps({"Size": len(VALID_MP4), "IsDir": False}), ""
        if action == "check":
            name = Path(cmd[cmd.index("--files-from-raw") + 1]).read_text(encoding="utf-8").strip()
            check_calls.append(name)
            assert "--download" in cmd
            return 0, name + "\n" if name == f_ok.name else "", ""
        return 1, "", "unexpected"

    monkeypatch.setattr(uploader, "_run_cmd", fake_run_cmd)
    settings = RuntimeSettings(
        rclone_remote="pikpak",
        rclone_remote_base_dir="Pornhub",
        min_file_size_bytes=64,
        rclone_verify_download=True,
    )
    res = await uploader.upload_file_batch(
        download_dir=dl_dir,
        uploader_folder="alice",
        files_by_viewkey={"vkok": f_ok, "vkbad": f_bad},
        settings=settings,
    )
    assert res.uploaded_viewkeys == ["vkok"]
    assert res.failed_viewkeys == ["vkbad"]
    assert set(check_calls) == {f_ok.name, f_bad.name}


async def test_failed_copy_keeps_source_and_never_trusts_an_old_remote_object(tmp_path, monkeypatch):
    local = tmp_path / "original.mp4"
    local.write_bytes(VALID_MP4)

    async def fake_run_cmd(cmd, **kwargs):
        if cmd[1] == "listremotes":
            return 0, "pikpak: pikpak\n", ""
        if cmd[1] == "mkdir":
            return 0, "", ""
        if cmd[1] == "copy":
            return 1, "", "transfer failed"
        raise AssertionError("A failed copy must not enter the local deletion path")

    monkeypatch.setattr(uploader, "_run_cmd", fake_run_cmd)
    result = await uploader.upload_file_batch(tmp_path, "fixture", {"vk": local},
                                              RuntimeSettings(min_file_size_bytes=64))
    assert result.failed_viewkeys == ["vk"] and not result.verified_sources
    assert local.read_bytes() == VALID_MP4


@pytest.mark.parametrize("mode", ["mismatched_hash", "hashless_skip", "hashless_skip_again", "hashless_copy"])
async def test_upload_retries_unverified_remote_objects_before_local_cleanup(tmp_path, monkeypatch, mode):
    path = tmp_path / "source.mp4"
    path.write_bytes(VALID_MP4)
    copied = []
    replacement = False

    def transfer_line(kwargs, message="Copied (new)"):
        kwargs["on_stderr_line"](json.dumps({
            "level": "debug" if message == "Unchanged skipping" else "info",
            "msg": message, "object": path.name,
        }))

    async def command(cmd, **kwargs):
        nonlocal replacement
        if cmd[1] == "listremotes":
            return 0, "primary: pikpak\n", ""
        if cmd[1] == "mkdir":
            return 0, "", ""
        if cmd[1] == "copy":
            copied.append(cmd)
            transfer_line(kwargs, "Copied (new)" if mode == "hashless_copy" else "Unchanged skipping")
            return 0, "", ""
        if cmd[1] == "copyto":
            copied.append(cmd)
            assert "--ignore-times" in cmd and not any(flag.startswith("--size-only") for flag in cmd)
            replacement = mode != "hashless_skip_again"
            transfer_line(kwargs, "Copied (replaced existing)" if replacement else "Unchanged skipping")
            return 0, "", ""
        if cmd[1] == "lsjson":
            meta = {"IsDir": False, "Size": len(VALID_MP4)}
            if mode == "mismatched_hash":
                meta["Hashes"] = {"md5": hashlib.md5(VALID_MP4 if replacement else b"corrupt").hexdigest()}
            return 0, json.dumps(meta), ""
        pytest.fail(f"Unexpected rclone command {cmd[1]}")

    monkeypatch.setattr(uploader, "_run_cmd", command)
    result = await uploader.upload_file_batch(tmp_path, "fixture", {"vk1": path}, RuntimeSettings(
        rclone_remote="primary", min_file_size_bytes=64, rclone_extra_flags="--size-only=true",
    ))
    assert len(copied) == (1 if mode == "hashless_copy" else 2)
    if mode == "hashless_skip_again":
        assert not result.verified_sources and result.failed_viewkeys == ["vk1"] and path.is_file()
    else:
        assert result.uploaded_viewkeys == ["vk1"]
        assert uploader.delete_verified_source(path, result.verified_sources["vk1"])
        assert not path.exists()


async def test_partial_rclone_batch_reconciles_only_confirmed_primary_copies(tmp_path, monkeypatch):
    paths = {key: tmp_path / f"{key}.mp4" for key in ["transferred", "matched", "skipped", "missing"]}
    for path in paths.values():
        path.write_bytes(VALID_MP4)
    verified = set()

    async def command(cmd, **kwargs):
        if cmd[1] == "listremotes":
            return 0, "primary: drive\n", ""
        if cmd[1] == "mkdir":
            return 0, "", ""
        if cmd[1] == "copy":
            kwargs["on_stderr_line"](json.dumps({"level": "info", "msg": "Copied (new)", "object": "transferred.mp4"}))
            return 7, "", "storageQuotaExceeded"
        if cmd[1] == "lsjson":
            name = cmd[5].rsplit("/", 1)[-1].removesuffix(".mp4")
            verified.add(name)
            if name == "missing":
                return 3, "", "object not found"
            meta = {"Size": len(VALID_MP4), "IsDir": False}
            if name == "matched":
                meta["Hashes"] = {"sha1": hashlib.sha1(VALID_MP4).hexdigest()}
            return 0, json.dumps(meta), ""
        pytest.fail(f"Unexpected rclone command {cmd[1]}")

    monkeypatch.setattr(uploader, "_run_cmd", command)
    result = await uploader.upload_file_batch(tmp_path, "fixture", paths, RuntimeSettings(
        rclone_remote="primary", min_file_size_bytes=64,
    ))
    assert verified == set(paths)
    assert set(result.uploaded_viewkeys) == set(result.verified_sources) == set(result.remote_paths) == {"transferred", "matched"}
    assert set(result.failed_viewkeys) == {"skipped", "missing"} and result.fatal_limit_error


async def test_hash_checks_cancel_between_one_mib_reads(tmp_path, monkeypatch):
    from app.cancel import StopRequested

    path = tmp_path / "large.mp4"
    stop = asyncio.Event()
    sizes = []

    class Stream:
        def __enter__(self):
            return self

        def __exit__(self, *args):
            pass

        def read(self, size):
            sizes.append(size)
            stop.set()
            return b"media"

    monkeypatch.setattr(Path, "open", lambda *args: Stream())
    with pytest.raises(StopRequested):
        await asyncio.to_thread(uploader._hash_file, path, "sha256", stop)
    assert sizes == [1024 * 1024]

async def test_run_cmd_timeout_terminates_subprocess():
    started = time.monotonic()
    rc, _, stderr = await uploader._run_cmd(
        [sys.executable, "-c", "import time; time.sleep(10)"],
        timeout=0.2,
    )
    elapsed = time.monotonic() - started

    assert rc == 124
    assert "超时" in stderr
    assert elapsed < 5.0


async def test_run_cmd_cancel_event_terminates_subprocess():
    cancel_event = asyncio.Event()
    task = asyncio.create_task(
        uploader._run_cmd(
            [sys.executable, "-c", "import time; time.sleep(10)"],
            timeout=30.0,
            cancel_event=cancel_event,
        )
    )
    await asyncio.sleep(0.2)
    cancel_event.set()

    rc, _, stderr = await asyncio.wait_for(task, timeout=5.0)
    assert rc == 130
    assert "取消" in stderr


async def test_probe_download_size_reads_range_total_without_body(tmp_path: Path):
    session = _FakeSession(
        [
            _FakeResponse(
                status=206,
                headers={"Content-Range": "bytes 0-0/123456789"},
                chunks=[],
            )
        ]
    )
    size = await downloader.probe_download_size(
        session,  # type: ignore[arg-type]
        "https://cdn.example/video.mp4",
        referer_url="https://www.pornhub.com/view_video.php?viewkey=vk_size",
        cookie_str="sess=abc",
    )

    assert size == 123456789
    _, kwargs = session.recorded_calls[0]
    assert kwargs["headers"]["Range"] == "bytes=0-0"
    assert kwargs["headers"]["Cookie"] == "sess=abc"
    assert kwargs["headers"]["Referer"].endswith("viewkey=vk_size")


async def test_uploader_streams_json_progress_and_caches_remote_session(tmp_path: Path, monkeypatch):
    dl_dir = tmp_path / "alice"
    dl_dir.mkdir()
    f1 = dl_dir / "Clip One [vk1].mp4"
    f2 = dl_dir / "Clip Two [vk2].mp4"
    f1.write_bytes(VALID_MP4)
    f2.write_bytes(VALID_MP4)

    # First exercise real streaming _run_cmd(on_stderr_line=...) on a subprocess
    streamed_lines: List[str] = []
    rc, _, _ = await uploader._run_cmd(
        [
            sys.executable,
            "-c",
            (
                "import json, sys; "
                "sys.stderr.write(json.dumps({'level':'notice','stats':{'bytes':50,'speed':100}}) + '\\n'); "
                "sys.stderr.flush()"
            ),
        ],
        timeout=5.0,
        on_stderr_line=streamed_lines.append,
    )
    assert rc == 0 and len(streamed_lines) == 1
    assert uploader.parse_rclone_json_line(streamed_lines[0])["stats"]["bytes"] == 50

    # Now verify upload_file_batch emits uploading/verifying progress and reuses UploadSessionCache
    cmd_actions: List[str] = []
    progress_events: List[tuple[str, int, int, float, str]] = []

    async def fake_run_cmd(cmd: List[str], **kwargs):
        action = cmd[1]
        cmd_actions.append(action)
        if action == "listremotes":
            return 0, "pikpak: pikpak\n", ""
        if action == "mkdir":
            return 0, "", ""
        if action == "copy":
            assert "--use-json-log" in cmd
            assert "--stats=300ms" in cmd
            assert "--log-level=INFO" in cmd
            assert "--stats-log-level=NOTICE" in cmd
            cb = kwargs.get("on_stderr_line")
            assert cb is not None
            list_file = Path(cmd[cmd.index("--files-from-raw") + 1])
            rel_name = list_file.read_text(encoding="utf-8").strip().splitlines()[0]
            cb(
                json.dumps(
                    {
                        "level": "notice",
                        "stats": {
                            "speed": 125_000_000,
                            "transferring": [
                                {
                                    "name": rel_name,
                                    "bytes": len(VALID_MP4) // 2,
                                    "size": len(VALID_MP4),
                                    "speed": 125_000_000,
                                }
                            ],
                        },
                    }
                )
            )
            cb(json.dumps({"level": "info", "msg": "Copied (new)", "object": rel_name}))
            return 0, "", ""
        if action == "lsjson":
            return 0, json.dumps({"Size": len(VALID_MP4), "IsDir": False}), ""
        return 1, "", "unexpected"

    monkeypatch.setattr(uploader, "_run_cmd", fake_run_cmd)
    settings = RuntimeSettings(rclone_remote="pikpak", rclone_remote_base_dir="Pornhub", min_file_size_bytes=64)
    cache = uploader.UploadSessionCache()

    def on_progress(vk: str, sent: int, total: int, speed: float, phase: str) -> None:
        progress_events.append((vk, sent, total, speed, phase))

    res1 = await uploader.upload_file_batch(
        download_dir=dl_dir,
        uploader_folder="alice",
        files_by_viewkey={"vk1": f1},
        settings=settings,
        session_cache=cache,
        on_progress=on_progress,
    )
    res2 = await uploader.upload_file_batch(
        download_dir=dl_dir,
        uploader_folder="alice",
        files_by_viewkey={"vk2": f2},
        settings=settings,
        session_cache=cache,
        on_progress=on_progress,
    )
    assert res1.uploaded_viewkeys == ["vk1"]
    assert res2.uploaded_viewkeys == ["vk2"]
    # Session cache prevents repeating listremotes and mkdir on the second upload to the same remote dir!
    assert cmd_actions.count("listremotes") == 1
    assert cmd_actions.count("mkdir") == 1
    assert cmd_actions.count("copy") == 2
    assert any(
        vk == "vk1" and phase == "uploading" and 0 < speed <= (len(VALID_MP4) // 2)
        for vk, _, _, speed, phase in progress_events
    )
    assert any(vk == "vk1" and phase == "verifying" and sent == len(VALID_MP4) for vk, sent, _, _, phase in progress_events)
    assert any(vk == "vk2" and phase == "uploading" for vk, _, _, _, phase in progress_events)


async def test_rclone_error_summary_strips_generic_fatal_tail_and_flags_drive_quota(tmp_path: Path, monkeypatch):
    # 1. Google Drive daily 750GB upload limit hidden above generic Fatal error tail
    err, fatal = uploader.summarize_rclone_error(
        [
            "Failed to copyto: googleapi: Error 403: User rate limit exceeded., userRateLimitExceeded",
            "Cancelling sync due to fatal error: googleapi: Error 403: User rate limit exceeded., userRateLimitExceeded",
            "Fatal error received - not attempting retries",
        ],
        rc=7,
        remote_type="drive",
        action="copyto",
    )
    assert "750GB" in err and fatal == err

    # 2. Storage quota exceeded
    err_q, fatal_q = uploader.summarize_rclone_error(
        [
            "googleapi: Error 403: The user's Drive storage quota has been exceeded., storageQuotaExceeded",
            "Fatal error received - not attempting retries",
        ],
        rc=7,
        remote_type="drive",
        action="copyto",
    )
    assert "存储空间已满" in err_q and fatal_q == err_q

    # 3. Google Drive rc=7 even when only generic fatal line was emitted
    err_rc7, fatal_rc7 = uploader.summarize_rclone_error(
        ["Fatal error received - not attempting retries"],
        rc=7,
        remote_type="drive",
        action="copyto",
    )
    assert "750GB" in err_rc7 and fatal_rc7 == err_rc7

    # 4. Non-quota error strips generic tail and does NOT flag fatal_limit_error
    err_net, fatal_net = uploader.summarize_rclone_error(
        [
            "Failed to copyto: Post https://www.googleapis.com/upload/drive/v3/files: connection reset by peer",
            "Fatal error received - not attempting retries",
        ],
        rc=1,
        remote_type="drive",
        action="copyto",
    )
    assert "connection reset by peer" in err_net
    assert "Fatal error received" not in err_net
    assert fatal_net == ""

    # 5. End-to-end streaming JSON stderr in upload_file_batch captures both msg & error fields
    dl_dir = tmp_path / "alice"
    dl_dir.mkdir()
    local_file = dl_dir / "Clip [vk1].mp4"
    local_file.write_bytes(VALID_MP4)

    async def fake_run_cmd(cmd: List[str], **kwargs):
        action = cmd[1]
        if action == "listremotes":
            return 0, "gd: drive\n", ""
        if action == "mkdir":
            return 0, "", ""
        if action == "copyto":
            cb = kwargs.get("on_stderr_line")
            assert cb is not None
            cb(
                json.dumps(
                    {
                        "level": "error",
                        "msg": "Failed to copyto",
                        "error": "googleapi: Error 403: User rate limit exceeded., userRateLimitExceeded",
                    }
                )
            )
            cb(json.dumps({"level": "error", "msg": "Fatal error received - not attempting retries"}))
            return 7, "", "Fatal error received - not attempting retries"
        return 1, "", "unexpected"

    monkeypatch.setattr(uploader, "_run_cmd", fake_run_cmd)
    settings = RuntimeSettings(rclone_remote="gd", rclone_remote_base_dir="Pornhub", min_file_size_bytes=64)
    res = await uploader.upload_file_batch(
        download_dir=dl_dir,
        uploader_folder="alice",
        files_by_viewkey={"vk1": local_file},
        settings=settings,
        on_progress=lambda *_: None,
        remote_names_by_viewkey={"vk1": "2026-11-26_Clip [vk1].mp4"},
    )
    assert res.failed_viewkeys == ["vk1"]
    assert "750GB" in res.error
    assert res.fatal_limit_error == res.error
    assert local_file.exists()


async def test_multi_remote_chain_session_cache_and_connection_test(tmp_path: Path, monkeypatch):
    # 1. RuntimeSettings.rclone_remote_chain deduplicates and normalizes delimiters/colons
    settings = RuntimeSettings(
        rclone_remote="gd1:",
        rclone_backup_remotes=" gd2:, GD1，gd3;\ngd2 ",
        rclone_remote_base_dir="Pornhub",
        min_file_size_bytes=64,
    )
    assert settings.rclone_remote_chain() == ["gd1", "gd2", "gd3"]

    # 2. UploadSessionCache caches remote_types per remote name independently
    dl_dir = tmp_path / "alice"
    dl_dir.mkdir()
    f1 = dl_dir / "Clip 1 [vk1].mp4"
    f2 = dl_dir / "Clip 2 [vk2].mp4"
    f3 = dl_dir / "Clip 3 [vk3].mp4"
    for fp in (f1, f2, f3):
        fp.write_bytes(VALID_MP4)

    seen_cmds: List[List[str]] = []

    async def fake_run_cmd(cmd: List[str], **kwargs):
        seen_cmds.append(list(cmd))
        action = cmd[1]
        if action == "listremotes":
            return 0, "pikpak: pikpak\ngd2: drive\n", ""
        if action == "mkdir":
            return 0, "", ""
        if action == "copy":
            list_file = Path(cmd[cmd.index("--files-from-raw") + 1])
            for name in list_file.read_text(encoding="utf-8").splitlines():
                kwargs["on_stderr_line"](json.dumps({"level": "info", "msg": "Copied (new)", "object": name}))
            return 0, "", ""
        if action == "lsjson":
            return 0, json.dumps({"Size": len(VALID_MP4), "IsDir": False}), ""
        return 1, "", "unexpected"

    monkeypatch.setattr(uploader, "_run_cmd", fake_run_cmd)
    cache = uploader.UploadSessionCache()
    s_pikpak = RuntimeSettings(rclone_remote="pikpak", rclone_remote_base_dir="Pornhub", min_file_size_bytes=64)
    s_gd2 = s_pikpak.model_copy(update={"rclone_remote": "gd2"})

    r1 = await uploader.upload_file_batch(dl_dir, "alice", {"vk1": f1}, s_pikpak, session_cache=cache)
    r2 = await uploader.upload_file_batch(dl_dir, "alice", {"vk2": f2}, s_gd2, session_cache=cache)
    r3 = await uploader.upload_file_batch(dl_dir, "alice", {"vk3": f3}, s_gd2, session_cache=cache)

    assert r1.uploaded_viewkeys == ["vk1"]
    assert r2.uploaded_viewkeys == ["vk2"]
    assert r3.uploaded_viewkeys == ["vk3"]
    assert cache.remote_types == {"pikpak": "pikpak", "gd2": "drive"}
    assert sum(1 for c in seen_cmds if c[1] == "listremotes") == 2
    copy_cmds = [c for c in seen_cmds if c[1] == "copy"]
    assert any("--pikpak-chunk-size=32Mi" in c for c in copy_cmds[:1])
    assert any("--drive-stop-on-upload-limit" in c for c in copy_cmds[1:2])

    # 3. test_rclone_remotes tests all configured remotes and allows root fallback for fresh backup
    async def fake_probe_cmd(cmd: List[str], **kwargs):
        action = cmd[1]
        if action == "version":
            return 0, "rclone v1.69.0\n", ""
        if action == "listremotes":
            return 0, "gd1: drive\ngd2: drive\ngd3: drive\n", ""
        if action == "lsd":
            target = cmd[2]
            if target == "gd1:Pornhub":
                return 0, "0 2026-11-26 alice\n", ""
            if target == "gd2:Pornhub":
                return 3, "", "directory not found"
            if target == "gd2:":
                return 0, "", ""
            if target == "gd3:Pornhub":
                return 1, "", "invalid_grant: token expired"
        return 1, "", "unexpected"

    monkeypatch.setattr(uploader, "_run_cmd", fake_probe_cmd)
    ok_all, msg_all, res_all = await uploader.test_rclone_remotes(
        RuntimeSettings(rclone_remote="gd1", rclone_backup_remotes="gd2", rclone_remote_base_dir="Pornhub")
    )
    assert ok_all is True
    assert "全部 2 个远端可用" in msg_all
    assert [r["ok"] for r in res_all] == [True, True]

    ok_part, msg_part, res_part = await uploader.test_rclone_remotes(
        RuntimeSettings(rclone_remote="gd1", rclone_backup_remotes="gd2, gd3", rclone_remote_base_dir="Pornhub")
    )
    assert ok_part is False
    assert "可用 2/3" in msg_part
    assert [r["ok"] for r in res_part] == [True, True, False]


async def test_upload_progress_smooths_chunk_bursts_splits_fallback_and_zeroes_finished_items(tmp_path: Path, monkeypatch):
    dl_dir = tmp_path / "alice"
    dl_dir.mkdir()
    f1 = dl_dir / "One [vk1].mp4"
    f2 = dl_dir / "Two [vk2].mp4"
    f1.write_bytes(VALID_MP4)
    f2.write_bytes(VALID_MP4)

    clock = 100.0
    monkeypatch.setattr(uploader.time, "monotonic", lambda: clock)
    progress_events: List[tuple[str, int, int, float, str]] = []
    mib = 1024 * 1024

    async def fake_run_cmd(cmd: List[str], **kwargs):
        nonlocal clock
        action = cmd[1]
        if action == "listremotes":
            return 0, "gd: drive\n", ""
        if action == "mkdir":
            return 0, "", ""
        if action == "copy":
            cb = kwargs["on_stderr_line"]
            # Tick 1 (t+0.3s): 64 MiB Google Drive chunk pre-read from RAM spikes rclone speed to 300 MB/s,
            # while f2 starts with speed=0 and must share stats.speed (40 MB/s / 2 = 20 MB/s), not double-count it.
            clock = 100.3
            cb(json.dumps({
                "level": "notice",
                "stats": {
                    "speed": 40 * mib,
                    "transferring": [
                        {"name": f1.name, "bytes": 64 * mib, "size": 256 * mib, "speed": 300 * mib, "speedAvg": 220 * mib},
                        {"name": f2.name, "bytes": 512 * 1024, "size": 256 * mib, "speed": 0, "speedAvg": 0},
                    ],
                },
            }))
            # Tick 2 (t+2.0s): f1 prefers speedAvg (24 MiB/s) over spiky speed (180 MiB/s).
            clock = 102.0
            cb(json.dumps({
                "level": "notice",
                "stats": {
                    "speed": 40 * mib,
                    "transferring": [
                        {"name": f1.name, "bytes": 128 * mib, "size": 256 * mib, "speed": 180 * mib, "speedAvg": 24 * mib},
                        {"name": f2.name, "bytes": 40 * mib, "size": 256 * mib, "speed": 20 * mib, "speedAvg": 20 * mib},
                    ],
                },
            }))
            # Tick 3 (t+3.0s): f1 completes and leaves transferring while f2 keeps uploading; f1 speed must drop to 0.
            clock = 103.0
            cb(json.dumps({"level": "info", "msg": "Copied (new)", "object": f1.name, "size": len(VALID_MP4)}))
            cb(json.dumps({
                "level": "notice",
                "stats": {
                    "speed": 20 * mib,
                    "transferring": [
                        {"name": f2.name, "bytes": 60 * mib, "size": 256 * mib, "speed": 20 * mib, "speedAvg": 20 * mib},
                    ],
                },
            }))
            cb(json.dumps({"level": "info", "msg": "Copied (new)", "object": f2.name, "size": len(VALID_MP4)}))
            return 0, "", ""
        if action == "lsjson":
            return 0, json.dumps({"Size": len(VALID_MP4), "IsDir": False}), ""
        return 1, "", "unexpected"

    monkeypatch.setattr(uploader, "_run_cmd", fake_run_cmd)
    settings = RuntimeSettings(rclone_remote="gd", rclone_remote_base_dir="Pornhub", min_file_size_bytes=64)
    res = await uploader.upload_file_batch(
        dl_dir,
        "alice",
        {"vk1": f1, "vk2": f2},
        settings,
        on_progress=lambda vk, sent, total, speed, phase: progress_events.append((vk, sent, total, speed, phase)),
    )
    assert set(res.uploaded_viewkeys) == {"vk1", "vk2"}

    vk1_up = [ev for ev in progress_events if ev[0] == "vk1" and ev[4] == "uploading"]
    vk2_up = [ev for ev in progress_events if ev[0] == "vk2" and ev[4] == "uploading"]
    # First 64 MiB chunk pre-read is damped to 64 MiB / 4.0s = 16 MiB/s instead of 220-300 MiB/s.
    assert vk1_up[0][3] == pytest.approx((64 * mib) / 4.0)
    # Second tick uses speedAvg (24 MiB/s) smoothed via rise-limited EWMA instead of spiky instantaneous speed (180 MiB/s).
    assert vk1_up[1][3] == pytest.approx(0.35 * (24 * mib) + 0.65 * (16 * mib))
    # Once vk1 completes while vk2 is still uploading, vk1 emits speed=0 so totals do not double-count.
    assert vk1_up[-1][3] == 0.0
    # Startup sub-1MiB bytes (512 KiB) must also be damped instead of emitting raw 20 MiB/s fallback spikes.
    assert vk2_up[0][3] == pytest.approx((512 * 1024) / 4.0)


def test_event_bus_caps_concurrent_upload_speeds_to_linux_nic_tx_ceiling(tmp_path: Path):
    from app.engine.events import EventBus, NetTxRateMeter, read_linux_net_bytes

    # 1. Verify /proc/net/dev parser ignores loopback and sums external NIC counters.
    proc_file = tmp_path / "net_dev"
    proc_file.write_text(
        "Inter-|   Receive                                                |  Transmit\n"
        " face |bytes    packets errs drop fifo frame compressed multicast|bytes    packets errs drop fifo colls carrier compressed\n"
        "    lo: 9000000    100    0    0    0     0          0         0  9000000    100    0    0    0     0       0          0\n"
        "  eth0: 100000000  50000  0    0    0     0          0         0  50000000  25000  0    0    0     0       0          0\n",
        encoding="ascii",
    )
    assert read_linux_net_bytes(str(proc_file)) == (100_000_000, 50_000_000)

    # 2. Verify EventBus proportionally scales concurrent upload speeds to real NIC TX minus download ACK overhead.
    mib = 1024 * 1024
    clock = 10.0
    rx_bytes = 0
    tx_bytes = 0
    meter = NetTxRateMeter(
        reader=lambda: (rx_bytes, tx_bytes),
        clock=lambda: clock,
        window_seconds=2.0,
        min_span_seconds=0.5,
        sample_interval=0.2,
    )
    bus = EventBus(net_tx_meter=meter, net_ceiling_active=lambda: True)
    sub = bus.subscribe()

    # Prime baseline during active download (t=10.0 -> t=11.0: 80 MiB/s RX, 61.6 MiB/s TX = 60 MiB/s upload + 1.6 MiB/s ACKs)
    bus.emit_item_progress(1, 10, 10 * mib, 100 * mib, 80 * mib, phase="downloading")
    clock = 11.0
    rx_bytes += 80 * mib
    tx_bytes += int(61.6 * mib)

    # Three concurrent rclone workers report 80 MiB/s each (240 MiB/s total from chunk pre-reads / instant dedup).
    bus.emit_item_progress(1, 101, 64 * mib, 256 * mib, 80 * mib, phase="uploading")
    bus.emit_item_progress(1, 102, 64 * mib, 256 * mib, 80 * mib, phase="uploading")
    bus.emit_item_progress(1, 103, 64 * mib, 256 * mib, 80 * mib, phase="uploading")

    snap = bus.live_progress_snapshot()
    total_reported = sum(snap[iid]["speed_bps"] for iid in (101, 102, 103))
    assert total_reported == pytest.approx(60 * mib, rel=0.01)
    assert all(snap[iid]["speed_bps"] == pytest.approx(20 * mib, rel=0.01) for iid in (101, 102, 103))

    # Subscribers must have received rescaled speeds for earlier items too (so frontend sum stays <= ceiling).
    latest_by_item = {}
    while not sub.empty():
        ev = sub.get_nowait()
        if ev["type"] == "item_progress":
            latest_by_item[ev["data"]["item_id"]] = ev["data"]["speed_bps"]
    assert sum(latest_by_item[iid] for iid in (101, 102, 103)) == pytest.approx(60 * mib, rel=0.01)

    # When real NIC TX is higher than reported sum (e.g., 100 MiB/s ceiling vs 45 MiB/s reported), no artificial cap occurs.
    clock = 12.0
    tx_bytes += 140 * mib  # 2-second avg TX = (61.6 + 140)/2 = 100.8 MiB/s, RX avg = 40 MiB/s -> ceiling = 100 MiB/s
    bus.emit_item_progress(1, 101, 100 * mib, 256 * mib, 15 * mib, phase="uploading")
    bus.emit_item_progress(1, 102, 100 * mib, 256 * mib, 15 * mib, phase="uploading")
    bus.emit_item_progress(1, 103, 100 * mib, 256 * mib, 15 * mib, phase="uploading")
    snap2 = bus.live_progress_snapshot()
    assert sum(snap2[iid]["speed_bps"] for iid in (101, 102, 103)) == pytest.approx(45 * mib, rel=0.01)


def test_rclone_copy_timeout_defaults_allow_user_overrides():
    defaults = uploader.build_rclone_copy_opts(RuntimeSettings())
    assert "--contimeout=20s" in defaults
    assert "--timeout=45s" in defaults

    custom = uploader.build_rclone_copy_opts(RuntimeSettings(rclone_extra_flags="--timeout=90s --contimeout 10s"))
    assert "--timeout=90s" in custom
    assert "--contimeout" in custom and "10s" in custom
    assert "--timeout=45s" not in custom
    assert "--contimeout=20s" not in custom


async def test_upload_budget_on_wait_fires_only_when_queued():
    budget = uploader.UploadBudget(1, max_bytes=64)
    first_waits = 0
    second_waits = 0
    released = asyncio.Event()
    second_acquired = asyncio.Event()

    async def hold_first():
        nonlocal first_waits
        async with budget.reserve(1, 64, None, on_wait=lambda: _inc_first()) as granted:
            assert granted == 1
            await released.wait()

    def _inc_first():
        nonlocal first_waits
        first_waits += 1

    def _inc_second():
        nonlocal second_waits
        second_waits += 1

    async def wait_second():
        async with budget.reserve(1, 64, None, on_wait=_inc_second) as granted:
            assert granted == 1
            second_acquired.set()

    t1 = asyncio.create_task(hold_first())
    await asyncio.sleep(0)
    t2 = asyncio.create_task(wait_second())
    await asyncio.sleep(0)
    assert first_waits == 0
    assert second_waits == 1
    assert not second_acquired.is_set()

    released.set()
    await asyncio.gather(t1, t2)
    assert second_acquired.is_set()
    assert second_waits == 1


def test_resolve_upload_buffer_budget_scales_with_memory_and_env_override(monkeypatch):
    mib = 1024 * 1024
    gib = 1024 * mib
    monkeypatch.delenv("PHDL_UPLOAD_BUFFER_BUDGET_MB", raising=False)

    assert uploader.resolve_upload_buffer_budget(memory_bytes=0) == 256 * mib
    assert uploader.resolve_upload_buffer_budget(memory_bytes=int(1.0 * gib)) == 256 * mib
    assert uploader.resolve_upload_buffer_budget(memory_bytes=int(1.5 * gib)) == 256 * mib
    # Nominal 2G / 4G / 6G / 8G KVM hosts report slightly less MemTotal due to kernel reservation
    assert uploader.resolve_upload_buffer_budget(memory_bytes=int(1.85 * gib)) == 384 * mib
    assert uploader.resolve_upload_buffer_budget(memory_bytes=int(3.8 * gib)) == 512 * mib
    assert uploader.resolve_upload_buffer_budget(memory_bytes=int(5.7 * gib)) == 768 * mib
    assert uploader.resolve_upload_buffer_budget(memory_bytes=int(7.7 * gib)) == 1024 * mib
    assert uploader.resolve_upload_buffer_budget(memory_bytes=32 * gib) == 1024 * mib

    # Explicit override and env override (plain MiB, size suffix, clamp, and auto/invalid fallback)
    monkeypatch.setenv("PHDL_UPLOAD_BUFFER_BUDGET_MB", "768")
    assert uploader.resolve_upload_buffer_budget(memory_bytes=1 * gib) == 768 * mib
    assert uploader.resolve_upload_buffer_budget(override="1Gi", memory_bytes=1 * gib) == 1024 * mib
    assert uploader.resolve_upload_buffer_budget(override="16", memory_bytes=4 * gib) == 64 * mib
    assert uploader.resolve_upload_buffer_budget(override="99999", memory_bytes=4 * gib) == 4096 * mib

    monkeypatch.setenv("PHDL_UPLOAD_BUFFER_BUDGET_MB", "auto")
    assert uploader.resolve_upload_buffer_budget(memory_bytes=int(3.8 * gib)) == 512 * mib
    monkeypatch.setenv("PHDL_UPLOAD_BUFFER_BUDGET_MB", "invalid")
    assert uploader.resolve_upload_buffer_budget(memory_bytes=int(3.8 * gib)) == 512 * mib


def test_memory_detection_parses_meminfo_and_cgroup_limits(tmp_path, monkeypatch):
    mib = 1024 * 1024
    gib = 1024 * mib
    meminfo = tmp_path / "meminfo"
    meminfo.write_text("MemTotal:        3993600 kB\nMemFree:          512000 kB\n", encoding="utf-8")
    assert uploader._read_host_memory_bytes(meminfo) == 3993600 * 1024

    # cgroup v2 nested hierarchy honors tighter ancestor/container limit and ignores "max"
    cg_root = tmp_path / "cg2"
    nested = cg_root / "system.slice" / "docker-test.scope"
    nested.mkdir(parents=True)
    (cg_root / "memory.max").write_text("max\n", encoding="utf-8")
    (cg_root / "system.slice" / "memory.max").write_text(f"{2 * gib}\n", encoding="utf-8")
    (nested / "memory.max").write_text(f"{1 * gib}\n", encoding="utf-8")
    proc_cg = tmp_path / "proc_cgroup_v2"
    proc_cg.write_text("0::/system.slice/docker-test.scope\n", encoding="utf-8")
    assert uploader._read_cgroup_memory_limit_bytes(proc_cg, cg_root) == 1 * gib

    # cgroup v1 ignores unlimited sentinel and honors finite limit
    cg1_root = tmp_path / "cg1"
    (cg1_root / "memory").mkdir(parents=True)
    (cg1_root / "memory" / "memory.limit_in_bytes").write_text("9223372036854771712\n", encoding="utf-8")
    proc_cg1 = tmp_path / "proc_cgroup_v1"
    proc_cg1.write_text("4:memory:/\n", encoding="utf-8")
    assert uploader._read_cgroup_memory_limit_bytes(proc_cg1, cg1_root) is None
    (cg1_root / "memory" / "memory.limit_in_bytes").write_text(f"{2 * gib}\n", encoding="utf-8")
    assert uploader._read_cgroup_memory_limit_bytes(proc_cg1, cg1_root) == 2 * gib

    # detect_available_memory_bytes takes the smaller of host RAM and cgroup limit
    monkeypatch.setattr(uploader, "_read_host_memory_bytes", lambda: 32 * gib)
    monkeypatch.setattr(uploader, "_read_cgroup_memory_limit_bytes", lambda: 1 * gib)
    assert uploader.detect_available_memory_bytes() == 1 * gib
    monkeypatch.delenv("PHDL_UPLOAD_BUFFER_BUDGET_MB", raising=False)
    assert uploader.resolve_upload_buffer_budget() == 256 * mib


async def test_adaptive_4g_budget_runs_six_drive_64m_uploads_and_still_serializes_unknown_backend():
    mib = 1024 * 1024
    gib = 1024 * mib
    budget_bytes = uploader.resolve_upload_buffer_budget(override="auto", memory_bytes=int(3.8 * gib))
    assert budget_bytes == 512 * mib

    budget = uploader.UploadBudget(6, max_bytes=budget_bytes)
    wait_calls = 0

    def _on_wait():
        nonlocal wait_calls
        wait_calls += 1

    # 6 concurrent Google Drive 64Mi transfers consume 384 MiB <= 512 MiB without queuing
    held = [budget.reserve(1, 64 * mib, None, on_wait=_on_wait) for _ in range(6)]
    entered = []
    try:
        for ctx in held:
            granted = await ctx.__aenter__()
            assert granted == 1
            entered.append(ctx)
        assert wait_calls == 0
    finally:
        for ctx in reversed(entered):
            await ctx.__aexit__(None, None, None)

    # Wrapped/unknown backends still request the full scaled budget so they stay serialized
    cmd = ["rclone", "copy", "source", "cryptremote:dest", "--transfers=4", "--buffer-size=8Mi"]
    requested, weight = uploader._copy_budget_request(cmd, "crypt", {}, 4, 100 * mib, budget_bytes=budget.max_bytes)
    assert requested == 4
    assert weight == 512 * mib


async def test_verify_remote_file_prefers_md5_over_sha256_and_reuses_prehash(tmp_path, monkeypatch):
    media = tmp_path / "clip.mp4"
    media.write_bytes(VALID_MP4)
    snap = uploader.file_snapshot(media)
    assert snap is not None

    meta = {
        "Size": len(VALID_MP4),
        "IsDir": False,
        "Hashes": {
            "sha256": hashlib.sha256(VALID_MP4).hexdigest(),
            "sha1": hashlib.sha1(VALID_MP4).hexdigest(),
            "md5": hashlib.md5(VALID_MP4).hexdigest(),
        },
    }

    async def fake_lsjson(cmd, **_kwargs):
        assert cmd[1] == "lsjson"
        return 0, json.dumps(meta), ""

    called_algos: List[str] = []
    real_hash_file = uploader._hash_file

    def tracked_hash_file(path, algorithm, stop):
        called_algos.append(algorithm)
        return real_hash_file(path, algorithm, stop)

    monkeypatch.setattr(uploader, "_run_cmd", fake_lsjson)
    monkeypatch.setattr(uploader, "_hash_file", tracked_hash_file)

    settings = RuntimeSettings(min_file_size_bytes=64)
    res = await uploader._verify_remote_file_detailed(
        "rclone", "gd:Pornhub/alice", tmp_path, media, "clip.mp4", snap, settings,
    )
    assert res.ok and not res.size_only
    assert called_algos == ["md5"]

    # When a matching MD5 prehash task is provided, _hash_file must not be called again.
    called_algos.clear()
    prehash_task = asyncio.create_task(asyncio.sleep(0, result=hashlib.md5(VALID_MP4).hexdigest()))
    res2 = await uploader._verify_remote_file_detailed(
        "rclone", "gd:Pornhub/alice", tmp_path, media, "clip.mp4", snap, settings,
        prehash=("md5", prehash_task),
    )
    assert res2.ok and not res2.size_only
    assert called_algos == []


async def test_drive_inline_checksum_skips_lsjson_for_confirmed_copy_and_falls_back_on_skip(tmp_path, monkeypatch):
    monkeypatch.delenv("RCLONE_IGNORE_CHECKSUM", raising=False)
    monkeypatch.delenv("RCLONE_IGNORE_SIZE", raising=False)

    f_new = tmp_path / "new.mp4"
    f_skip = tmp_path / "existing.mp4"
    f_new.write_bytes(VALID_MP4)
    f_skip.write_bytes(VALID_MP4)

    lsjson_targets: List[str] = []
    hash_calls: List[str] = []
    real_hash_file = uploader._hash_file

    def tracked_hash(path, algorithm, stop):
        hash_calls.append(f"{path.name}:{algorithm}")
        return real_hash_file(path, algorithm, stop)

    async def fake_run_cmd(cmd, **kwargs):
        action = cmd[1]
        if action == "listremotes":
            return 0, "gd: drive\n", ""
        if action == "mkdir":
            return 0, "", ""
        if action == "copy":
            assert "--ignore-checksum" not in cmd
            # Only new.mp4 was actually uploaded; existing.mp4 was skipped via --size-only.
            kwargs["on_stderr_line"](json.dumps({
                "level": "info", "msg": "Copied (new)", "object": "new.mp4", "size": len(VALID_MP4),
            }))
            return 0, "", ""
        if action == "lsjson":
            target = cmd[5].rsplit("/", 1)[-1]
            lsjson_targets.append(target)
            return 0, json.dumps({
                "Size": len(VALID_MP4),
                "IsDir": False,
                "Hashes": {"md5": hashlib.md5(VALID_MP4).hexdigest()},
            }), ""
        pytest.fail(f"Unexpected rclone command: {cmd}")

    monkeypatch.setattr(uploader, "_run_cmd", fake_run_cmd)
    monkeypatch.setattr(uploader, "_hash_file", tracked_hash)

    # Default rclone_checksum_mode="auto" enables inline streaming verification on Google Drive
    # without needing to toggle the legacy rclone_ignore_checksum flag.
    settings = RuntimeSettings(
        rclone_remote="gd",
        rclone_ignore_size=False,
        rclone_verify_download=False,
        min_file_size_bytes=64,
    )
    assert settings.rclone_checksum_mode == "auto"
    res = await uploader.upload_file_batch(
        tmp_path, "alice", {"vk_new": f_new, "vk_skip": f_skip}, settings,
    )
    assert res.uploaded_viewkeys == ["vk_new", "vk_skip"]
    assert not res.failed_viewkeys
    # new.mp4 used rclone inline checksum (0 lsjson, 0 local re-hash); skipped existing.mp4 fell back to lsjson+md5.
    assert lsjson_targets == ["existing.mp4"]
    assert hash_calls == ["existing.mp4:md5"]

    # Mode matrix and guard rails across backends, flags, and env vars.
    drive_opts = uploader.build_rclone_copy_opts(settings, remote_type="drive")
    pikpak_opts = uploader.build_rclone_copy_opts(settings, remote_type="pikpak")
    union_opts = uploader.build_rclone_copy_opts(settings, remote_type="union")
    assert "--ignore-checksum" not in drive_opts
    assert "--ignore-checksum" in pikpak_opts
    assert "--ignore-checksum" in union_opts
    assert "--ignore-checksum" in uploader.build_rclone_copy_opts(
        RuntimeSettings(rclone_checksum_mode="ignore"), remote_type="drive",
    )
    assert "--ignore-checksum" not in uploader.build_rclone_copy_opts(
        RuntimeSettings(rclone_checksum_mode="always"), remote_type="pikpak",
    )

    assert uploader._can_trust_rclone_inline_verify("drive", settings, drive_opts) is True
    assert uploader._can_trust_rclone_inline_verify("onedrive", settings, drive_opts) is True
    assert uploader._can_trust_rclone_inline_verify("dropbox", settings, drive_opts) is True
    assert uploader._can_trust_rclone_inline_verify("pikpak", settings, drive_opts) is False
    assert uploader._can_trust_rclone_inline_verify("s3", settings, drive_opts) is False
    assert uploader._can_trust_rclone_inline_verify("union", settings, drive_opts) is False
    assert uploader._can_trust_rclone_inline_verify("crypt", settings, drive_opts) is False
    assert uploader._can_trust_rclone_inline_verify(
        "pikpak", RuntimeSettings(rclone_checksum_mode="always"), drive_opts,
    ) is False
    assert uploader._can_trust_rclone_inline_verify(
        "drive", RuntimeSettings(rclone_checksum_mode="ignore"), drive_opts,
    ) is False
    assert uploader._can_trust_rclone_inline_verify("drive", settings, [*drive_opts, "--ignore-size"]) is False
    assert uploader._can_trust_rclone_inline_verify(
        "drive", RuntimeSettings(rclone_checksum_mode="auto", rclone_verify_download=True), drive_opts,
    ) is False
    monkeypatch.setenv("RCLONE_IGNORE_CHECKSUM", "true")
    assert uploader._can_trust_rclone_inline_verify("drive", settings, drive_opts) is False


async def test_multi_remote_relay_auto_switches_checksum_strategy_per_remote(tmp_path, monkeypatch):
    monkeypatch.delenv("RCLONE_IGNORE_CHECKSUM", raising=False)
    monkeypatch.delenv("RCLONE_IGNORE_SIZE", raising=False)

    files = {}
    for idx, label in enumerate(("gd1", "gd2", "pikpak", "union")):
        fp = tmp_path / f"clip_{idx}_{label}.mp4"
        fp.write_bytes(VALID_MP4)
        files[label] = fp

    copy_flags: Dict[str, bool] = {}
    lsjson_remotes: List[str] = []

    async def fake_run_cmd(cmd, **kwargs):
        action = cmd[1]
        if action == "listremotes":
            return 0, "gd1: drive\ngd2: drive\npikpak: pikpak\npool: union\n", ""
        if action == "mkdir":
            return 0, "", ""
        if action == "copy":
            target_remote = cmd[3].split(":", 1)[0]
            copy_flags[target_remote] = "--ignore-checksum" in cmd
            list_file = Path(cmd[cmd.index("--files-from-raw") + 1])
            for name in list_file.read_text(encoding="utf-8").splitlines():
                kwargs["on_stderr_line"](json.dumps({
                    "level": "info", "msg": "Copied (new)", "object": name, "size": len(VALID_MP4),
                }))
            return 0, "", ""
        if action == "lsjson":
            lsjson_remotes.append(cmd[5].split(":", 1)[0])
            return 0, json.dumps({"Size": len(VALID_MP4), "IsDir": False}), ""
        pytest.fail(f"Unexpected rclone command: {cmd}")

    monkeypatch.setattr(uploader, "_run_cmd", fake_run_cmd)
    cache = uploader.UploadSessionCache()
    base = RuntimeSettings(rclone_remote="gd1", rclone_backup_remotes="gd2,pikpak,pool", min_file_size_bytes=64)

    for remote_name, key in (("gd1", "gd1"), ("gd2", "gd2"), ("pikpak", "pikpak"), ("pool", "union")):
        res = await uploader.upload_file_batch(
            tmp_path,
            "alice",
            {f"vk_{key}": files[key]},
            base.model_copy(update={"rclone_remote": remote_name}),
            session_cache=cache,
        )
        assert res.uploaded_viewkeys == [f"vk_{key}"]

    # gd1 & gd2 (drive) omit --ignore-checksum and skip lsjson; pikpak & pool (union) pass --ignore-checksum and run lsjson.
    assert copy_flags == {"gd1": False, "gd2": False, "pikpak": True, "pool": True}
    assert lsjson_remotes == ["pikpak", "pool"]


async def test_drive_prehash_overlaps_copy_and_cancels_cleanly_while_waiting_on_sem(tmp_path, monkeypatch):
    media = tmp_path / "video.mp4"
    media.write_bytes(VALID_MP4)

    hash_started_during_copy = False
    hash_count = 0
    real_hash_file = uploader._hash_file

    def tracked_hash(path, algorithm, stop):
        nonlocal hash_count
        hash_count += 1
        return real_hash_file(path, algorithm, stop)

    async def fake_run_cmd(cmd, **kwargs):
        nonlocal hash_started_during_copy
        action = cmd[1]
        if action == "listremotes":
            return 0, "gd: drive\n", ""
        if action == "mkdir":
            return 0, "", ""
        if action == "copy":
            assert "--ignore-checksum" in cmd
            # Give the background prehash task time to complete while copy is running.
            for _ in range(20):
                if hash_count > 0:
                    hash_started_during_copy = True
                    break
                await asyncio.sleep(0.01)
            kwargs["on_stderr_line"](json.dumps({
                "level": "info", "msg": "Copied (new)", "object": "video.mp4", "size": len(VALID_MP4),
            }))
            return 0, "", ""
        if action == "lsjson":
            return 0, json.dumps({
                "Size": len(VALID_MP4),
                "IsDir": False,
                "Hashes": {
                    "sha256": hashlib.sha256(VALID_MP4).hexdigest(),
                    "md5": hashlib.md5(VALID_MP4).hexdigest(),
                },
            }), ""
        pytest.fail(f"Unexpected rclone command: {cmd}")

    monkeypatch.setattr(uploader, "_run_cmd", fake_run_cmd)
    monkeypatch.setattr(uploader, "_hash_file", tracked_hash)

    settings = RuntimeSettings(rclone_remote="gd", rclone_checksum_mode="ignore", min_file_size_bytes=64)
    cache = uploader.UploadSessionCache()
    res = await uploader.upload_file_batch(tmp_path, "alice", {"vk1": media}, settings, session_cache=cache)
    assert res.uploaded_viewkeys == ["vk1"]
    assert hash_started_during_copy is True
    assert hash_count == 1

    # Now hold the shared hash_sem from outside and fail rclone copy: cleanup must not block or leak permits.
    cache.hash_sem = asyncio.Semaphore(1)
    await cache.hash_sem.acquire()

    async def failing_copy(cmd, **_kwargs):
        if cmd[1] == "copy":
            await asyncio.sleep(0.01)
            return 1, "", "network reset"
        return 0, "", ""

    monkeypatch.setattr(uploader, "_run_cmd", failing_copy)
    res_fail = await asyncio.wait_for(
        uploader.upload_file_batch(tmp_path, "alice", {"vk2": media}, settings, session_cache=cache),
        timeout=2.0,
    )
    assert res_fail.failed_viewkeys == ["vk2"]
    cache.hash_sem.release()
    # Semaphore permit count must still be intact (1 available).
    assert not cache.hash_sem.locked()
    await asyncio.wait_for(cache.hash_sem.acquire(), timeout=0.5)
    cache.hash_sem.release()


def test_event_bus_stop_upload_speed_and_clear_item_progress_prevent_stale_rebroadcast():
    from app.engine.events import EventBus

    mib = 1024 * 1024
    bus = EventBus()
    bus._net_tx_meter.upload_ceiling_bps = lambda: 40.0 * mib  # type: ignore[method-assign]
    bus._net_ceiling_active = lambda: True  # type: ignore[method-assign]

    q = bus.subscribe()
    bus.emit_item_progress(7, 101, 64 * mib, 256 * mib, 30 * mib, phase="uploading")
    bus.emit_item_progress(7, 102, 64 * mib, 256 * mib, 30 * mib, phase="uploading")
    while not q.empty():
        q.get_nowait()

    # Stopping item 101's upload speed excludes it from ceiling rescaling and immediately broadcasts 0 speed.
    bus.stop_item_upload_speed(101)
    assert bus.live_progress_snapshot()[101]["speed_bps"] == 0.0
    zero_ev = q.get_nowait()
    assert zero_ev["type"] == "item_progress"
    assert zero_ev["data"]["item_id"] == 101
    assert zero_ev["data"]["speed_bps"] == 0.0

    bus.emit_item_progress(7, 102, 128 * mib, 256 * mib, 30 * mib, phase="uploading")
    drained = []
    while not q.empty():
        drained.append(q.get_nowait())
    assert all(ev["data"]["item_id"] != 101 for ev in drained if ev["type"] == "item_progress")
    assert bus.live_progress_snapshot()[102]["speed_bps"] == pytest.approx(30 * mib, rel=0.01)

    # clear_item_progress removes item 101 and emits a cleared marker for live clients.
    bus.clear_item_progress(101)
    assert 101 not in bus.live_progress_snapshot()
    clear_ev = q.get_nowait()
    assert clear_ev["type"] == "item_progress"
    assert clear_ev["data"] == {"job_id": 7, "item_id": 101, "cleared": True}

    # Backpressure must preserve cleared control markers even when the subscriber queue is full of telemetry.
    for i in range(520):
        q.publish({"type": "log", "data": {"id": i, "message": "noise"}})
    assert q.full()
    q.publish({"type": "item_progress", "data": {"job_id": 7, "item_id": 102, "cleared": True}})
    queued_items = []
    while not q.empty():
        queued_items.append(q.get_nowait())
    assert any(
        ev["type"] == "item_progress" and ev["data"].get("cleared") is True and ev["data"].get("item_id") == 102
        for ev in queued_items
    )

    # Cancelling jobs must never emit item_progress clears after stop.
    bus.set_job_cancelling(7)
    cancel_ev = q.get_nowait()
    assert cancel_ev["type"] == "job_cancelling"
    bus.clear_item_progress(102)
    assert q.empty()


async def test_uploader_copyto_summary_stats_after_copied_and_failed_copy_zero_speed(tmp_path: Path, monkeypatch):
    dl_dir = tmp_path / "alice"
    dl_dir.mkdir()
    f_ok = dl_dir / "Clip One [vk_ok].mp4"
    f_fail = dl_dir / "Clip Two [vk_fail].mp4"
    f_ok.write_bytes(VALID_MP4)
    f_fail.write_bytes(VALID_MP4)

    async def fake_run_cmd(cmd: List[str], **kwargs):
        action = cmd[1]
        if action == "listremotes":
            return 0, "drive: drive\n", ""
        if action == "mkdir":
            return 0, "", ""
        if action == "copyto":
            cb = kwargs.get("on_stderr_line")
            assert cb is not None
            remote_dest = cmd[3]
            remote_name = remote_dest.rsplit("/", 1)[-1]
            if "vk_ok" in remote_name:
                cb(json.dumps({
                    "level": "notice",
                    "stats": {
                        "bytes": len(VALID_MP4) // 2,
                        "speed": 40_000_000,
                        "transferring": [{
                            "name": remote_name,
                            "bytes": len(VALID_MP4) // 2,
                            "size": len(VALID_MP4),
                            "speed": 40_000_000,
                        }],
                    },
                }))
                cb(json.dumps({"level": "info", "msg": "Copied (new)", "object": remote_name, "size": len(VALID_MP4)}))
                # Final exit summary emitted by rclone after Copied (transferring is empty, stats.bytes == size).
                cb(json.dumps({
                    "level": "notice",
                    "stats": {
                        "bytes": len(VALID_MP4),
                        "speed": 35_000_000,
                        "transferring": [],
                    },
                }))
                return 0, "", ""
            # Failing copyto: transfers half then exits with rc=1 without Copied or empty transferring.
            cb(json.dumps({
                "level": "notice",
                "stats": {
                    "bytes": len(VALID_MP4) // 2,
                    "speed": 25_000_000,
                    "transferring": [{
                        "name": remote_name,
                        "bytes": len(VALID_MP4) // 2,
                        "size": len(VALID_MP4),
                        "speed": 25_000_000,
                    }],
                },
            }))
            return 1, "", "connection reset by peer"
        return 1, "", "unexpected"

    monkeypatch.setattr(uploader, "_run_cmd", fake_run_cmd)
    settings = RuntimeSettings(rclone_remote="drive", rclone_remote_base_dir="Pornhub", min_file_size_bytes=64)
    events: List[tuple[str, int, int, float, str]] = []

    res = await uploader.upload_file_batch(
        download_dir=dl_dir,
        uploader_folder="alice",
        files_by_viewkey={"vk_ok": f_ok, "vk_fail": f_fail},
        remote_names_by_viewkey={
            "vk_ok": "2026-12-08_Clip One [vk_ok].mp4",
            "vk_fail": "2026-12-08_Clip Two [vk_fail].mp4",
        },
        settings=settings,
        on_progress=lambda vk, sent, total, speed, phase: events.append((vk, sent, total, speed, phase)),
    )
    assert res.uploaded_viewkeys == ["vk_ok"]
    assert res.failed_viewkeys == ["vk_fail"]

    ok_events = [e for e in events if e[0] == "vk_ok" and e[4] == "uploading"]
    assert ok_events and ok_events[-1][3] == 0.0 and ok_events[-1][1] == len(VALID_MP4)

    fail_events = [e for e in events if e[0] == "vk_fail" and e[4] == "uploading"]
    assert fail_events and fail_events[-1][3] == 0.0 and fail_events[-1][1] == len(VALID_MP4) // 2
