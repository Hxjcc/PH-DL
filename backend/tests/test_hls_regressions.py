"""Playlist identity, fallbacks, and separate audio regressions."""

import asyncio
import json
import os
import stat
import threading
from contextlib import contextmanager
from pathlib import Path

import aiohttp
import pytest
from aiohttp import web
from aiohttp.test_utils import TestServer

from app.config import SelectorSettings
from app.parsers.http_session import TaskHttpContext
from app.parsers.video import MediaSource
from app.services import hls_downloader as hls, playback
from tests.media_fixtures import mp4_payload
from tests.test_download_performance import hls_args, wait_for


@pytest.mark.parametrize("attribute", ["has_multiple_maps", "has_map_byterange", "is_endlist"])
async def test_native_hls_rejects_playlists_it_cannot_assemble(tmp_path, attribute):
    first = '#EXT-X-MAP:URI="init.mp4"' + (',BYTERANGE="20@0"' if attribute == "has_map_byterange" else "")
    second = '#EXT-X-MAP:URI="other.mp4"\n' if attribute == "has_multiple_maps" else ""
    endlist = "#EXT-X-ENDLIST\n" if attribute != "is_endlist" else ""
    body = f"#EXTM3U\n{first}\n#EXTINF:2,\nfirst.m4s\n{second}#EXTINF:2,\nsecond.m4s\n{endlist}"
    parsed = hls.parse_hls_media_playlist(body, "https://media.xhcdn.com/index.m3u8")
    assert getattr(parsed, attribute) == (attribute != "is_endlist")
    requests = []

    async def serve(request):
        requests.append(request.path)
        return web.Response(text=body)

    app = web.Application()
    app.router.add_get("/{path:.*}", serve)
    async with TestServer(app) as server, aiohttp.ClientSession() as session:
        outcome = await hls._download_hls_aiohttp(**hls_args(server, session, tmp_path))
    assert not outcome.ok and outcome.non_retryable and outcome.error and requests == ["/video/index.m3u8"]


@pytest.mark.parametrize("changed", ["signature", "init_query", "segment_query"])
async def test_native_hls_resumes_only_matching_resource_query_parameters(tmp_path, changed):
    renewed = False
    hits = []

    async def serve(request):
        if request.path.endswith(".m3u8"):
            signature = "new" if renewed else "old"
            init = 2 if renewed and changed == "init_query" else 1
            segment = 2 if renewed and changed == "segment_query" else 1
            return web.Response(text=(
                f'#EXTM3U\n#EXT-X-MAP:URI="init.mp4?track={init}&token={signature}"\n'
                f"#EXTINF:4,\nseg0.m4s?track={segment}&sig={signature}\n"
                f"#EXTINF:4,\nseg1.m4s?track={segment}&sig={signature}\n#EXT-X-ENDLIST\n"
            ))
        hits.append(request.path.rsplit("/", 1)[-1])
        return web.Response(body=f"{hits[-1]}:{request.query['track']}".encode())

    app = web.Application()
    app.router.add_get("/{path:.*}", serve)
    folder = tmp_path / "resume.hls"
    async with TestServer(app) as server, aiohttp.ClientSession() as session:
        args = hls_args(server, session, folder)
        assert (await hls._download_hls_aiohttp(**args)).ok
        old = hls._read_hls_manifest(folder)
        saved = b"init.mp4:1seg0.m4s:1"
        (folder / "stream.mp4").unlink()
        (folder / "stream.part").write_bytes(saved)
        hls._write_hls_manifest_atomic(folder, {**old, "completed_segments": 1, "stream_bytes": len(saved)})

        renewed = True
        hits.clear()
        assert (await hls._download_hls_aiohttp(**args)).ok

    same_identity = changed == "signature"
    assert (hls._read_hls_manifest(folder)["playlist_id"] == old["playlist_id"]) == same_identity
    assert set(hits) == ({"seg1.m4s"} if same_identity else {"init.mp4", "seg0.m4s", "seg1.m4s"})


def hls_download_args(tmp_path, **kwargs):
    url = "https://media.xhcdn.com/stream.m3u8"
    return dict(
        session=None, parse_ctx=TaskHttpContext(), selectors=SelectorSettings(), viewkey="xhFixture1",
        title="Fixture", playlist_url=url, page_url="", referer_url="", quality="720p",
        download_dir=tmp_path / "downloads", temp_dir=tmp_path / "temp", max_attempts=1, min_file_size_bytes=16,
    ) | kwargs


@pytest.mark.parametrize("cancelled", [False, True])
async def test_hls_removes_unpublished_remux_before_reservation_and_after_failure(tmp_path, monkeypatch, cancelled):
    stop = asyncio.Event()
    body = "#EXTM3U\n#EXTINF:4,\nseg0.ts\n#EXT-X-ENDLIST\n"

    async def serve(request):
        if request.path.endswith(".m3u8"):
            return web.Response(text=body)
        return web.Response(body=mp4_payload())

    app = web.Application()
    app.router.add_get("/{path:.*}", serve)

    folder = tmp_path / "temp" / "Fixture [xhFixture1].hls"
    draft = folder / "remuxed.mp4"

    async def failed_remux(**kwargs):
        kwargs["output_path"].write_bytes(b"new remux draft")
        if cancelled:
            stop.set()
        return False, "fixture failure"

    monkeypatch.setattr(hls, "_remux_stream_to_mp4", failed_remux)
    monkeypatch.setattr(hls.shutil, "which", lambda _: "ffmpeg")

    async with TestServer(app) as server, aiohttp.ClientSession() as session:
        playlist_url = str(server.make_url("/stream.m3u8"))
        # First complete aiohttp segment download to produce stream.mp4 + valid aiohttp manifest
        pre = await hls._download_hls_aiohttp(**hls_args(server, session, folder, playlist_url=playlist_url, viewkey="xhFixture1", quality="720p"))
        assert pre.ok
        original = folder / "stream.mp4"
        manifest = hls._read_hls_manifest(folder)
        draft.write_bytes(b"previous remux draft")

        class Budget:
            @contextmanager
            def reserve(self, size):
                if size > 0:
                    assert size == original.stat().st_size
                    assert not draft.exists()
                yield

        result = await hls.download_hls_to_mp4(
            **hls_download_args(tmp_path, session=session, playlist_url=playlist_url, cancel_event=stop),
            disk_budget=Budget(),
        )
    assert not result.success and result.cancelled == cancelled
    assert not draft.exists() and original.read_bytes() == mp4_payload()
    assert hls._read_hls_manifest(folder) == manifest


async def test_native_hls_follows_single_track_master_playlist(tmp_path, monkeypatch):
    master = (
        "#EXTM3U\n"
        "#EXT-X-STREAM-INF:BANDWIDTH=1000000,RESOLUTION=1280x720\n720p.m3u8\n"
        "#EXT-X-STREAM-INF:BANDWIDTH=2000000,RESOLUTION=1920x1080\n1080p.m3u8\n"
    )
    media = "#EXTM3U\n#EXTINF:4,\nseg0.ts\n#EXT-X-ENDLIST\n"
    hits = []

    async def serve(request):
        hits.append(request.path)
        if request.path == "/master.m3u8":
            return web.Response(text=master)
        if request.path == "/720p.m3u8":
            return web.Response(text=media)
        return web.Response(body=bytes([0x47]) + bytes(187))

    app = web.Application()
    app.router.add_get("/{path:.*}", serve)
    monkeypatch.setattr(hls.shutil, "which", lambda _: "ffmpeg")

    async def remux(command, **kwargs):
        Path(command[-1]).write_bytes(mp4_payload())
        return 0, ""

    monkeypatch.setattr(hls, "_run_ffmpeg", remux)
    async with TestServer(app) as server, aiohttp.ClientSession() as session:
        result = await hls.download_hls_to_mp4(**hls_download_args(
            tmp_path, session=session, playlist_url=str(server.make_url("/master.m3u8")),
        ))
    assert result.success and result.quality == "720p"
    assert hits == ["/master.m3u8", "/720p.m3u8", "/seg0.ts"]


async def test_separate_hls_audio_returns_clear_non_retryable_error(tmp_path, monkeypatch):
    master = (
        '#EXTM3U\n#EXT-X-MEDIA:TYPE=AUDIO,GROUP-ID="a",NAME="Default",DEFAULT=YES,URI="audio.m3u8"\n'
        '#EXT-X-STREAM-INF:BANDWIDTH=1000000,RESOLUTION=1280x720,AUDIO="a"\n720p.m3u8\n'
        '#EXT-X-STREAM-INF:BANDWIDTH=2000000,RESOLUTION=1920x1080,AUDIO="a"\n1080p.m3u8\n'
    )
    hits = []

    async def serve_master(request):
        hits.append(request.path)
        return web.Response(text=master)

    app = web.Application()
    app.router.add_get("/master.m3u8", serve_master)
    monkeypatch.setattr(hls.shutil, "which", lambda _: "ffmpeg")
    async with TestServer(app) as server, aiohttp.ClientSession() as session:
        result = await hls.download_hls_to_mp4(**hls_download_args(
            tmp_path, session=session, playlist_url=str(server.make_url("/master.m3u8")), max_attempts=3,
        ))
    assert not result.success and not result.retryable and "音视频分离" in result.error
    assert hits == ["/master.m3u8"]


async def test_playback_rewrites_chosen_video_and_audio_to_authenticated_nested_playlists(tmp_path, monkeypatch):
    app = web.Application()

    async def nested(request):
        return web.Response(text=f"#EXTM3U\n#EXTINF:4,\n{request.path[1:]}-segment\n#EXT-X-ENDLIST\n")

    app.router.add_get("/{track}", nested)
    monkeypatch.setattr(playback, "_media_url", lambda url: url.startswith("http://127.0.0.1:"))
    service = playback.PlaybackService()
    try:
        async with TestServer(app) as server:
            source = MediaSource(str(server.make_url("/video")), "720p", str(server.make_url("/audio")), 1000000)
            entry = playback._Playback("xhFixture1", (source,), "", "", None, float("inf"), format="hls", site="xhamster")
            service._sessions["ticket"] = entry
            master = await service.playlist("xhFixture1", "ticket", 0)
            assert b'TYPE=AUDIO' in master.body and b'URI="seg/1"' in master.body and b"\nseg/0\n" in master.body
            for index in (0, 1):
                response = await service.segment("xhFixture1", "ticket", 0, index, None)
                assert b"#EXT-X-ENDLIST" in response.body and b"127.0.0.1" not in response.body
    finally:
        await service.aclose()


def test_temp_list_reuses_bounded_manifest_reader_when_file_grows_after_stat(tmp_path, monkeypatch):
    from app.config import EnvSettings
    from app.engine.events import EventBus
    from app.engine.task_manager import TaskManager

    env = EnvSettings(data_dir=tmp_path)
    folder = env.temp_dir / "Fixture [xhFixture1].hls"
    folder.mkdir(parents=True)
    (folder / "stream.part").write_bytes(b"resume bytes")
    manifest = folder / "manifest.json"
    manifest.write_text(json.dumps({"viewkey": "wrong", "quality": "720"}), encoding="utf-8")
    original_open = hls.os.open

    def grow_on_open(path, flags, *args, **kwargs):
        if path == manifest:
            with manifest.open("ab") as output:
                output.write(b" " * (hls._MAX_MANIFEST_BYTES + 1))
        return original_open(path, flags, *args, **kwargs)

    with monkeypatch.context() as patch:
        patch.setattr(hls.os, "open", grow_on_open)
        assert hls._read_hls_manifest(folder) is None
    manager = TaskManager(env, None, EventBus())
    [checkpoint] = manager.list_temp_files()
    assert checkpoint["viewkey"] == "xhFixture1" and not checkpoint["verified_checkpoint"]


def test_manifest_reader_rejects_symlink_before_opening(tmp_path, monkeypatch):
    manifest = tmp_path / "manifest.json"
    manifest.write_text('{"viewkey":"fixture"}', encoding="utf-8")
    real_lstat = Path.lstat
    link_metadata = os.stat_result((stat.S_IFLNK | 0o777, *real_lstat(manifest)[1:]))
    monkeypatch.setattr(Path, "lstat", lambda path: link_metadata if path == manifest else real_lstat(path))

    def unexpected_open(*args, **kwargs):
        pytest.fail("Manifest symlinks must be rejected before opening")

    monkeypatch.setattr(hls.os, "open", unexpected_open)
    assert hls._read_hls_manifest(tmp_path) is None


@pytest.mark.parametrize("failure", ["moov atom not found", "Invalid data found when processing input", "Error opening input"])
async def test_corrupt_hls_input_is_isolated_for_one_fresh_fetch(tmp_path, monkeypatch, failure):
    hits = []
    good = mp4_payload()

    async def serve(request):
        if request.path.endswith(".m3u8"):
            return web.Response(text="#EXTM3U\n#EXTINF:4,\nseg.ts\n#EXT-X-ENDLIST\n")
        hits.append(request.path)
        return web.Response(body=good if len(hits) > 1 else b"x" * len(good))

    async def remux(input_path, output_path, **kwargs):
        if input_path.read_bytes() != good:
            return False, failure
        assert (input_path.parent / hls._BAD_STREAM).is_file()
        output_path.write_bytes(good)
        return True, ""

    app = web.Application()
    app.router.add_get("/{path:.*}", serve)
    monkeypatch.setattr(hls.shutil, "which", lambda _: "ffmpeg")
    monkeypatch.setattr(hls, "_remux_stream_to_mp4", remux)
    async with TestServer(app) as server, aiohttp.ClientSession() as session:
        result = await hls.download_hls_to_mp4(**hls_download_args(
            tmp_path, session=session, playlist_url=str(server.make_url("/stream.m3u8")),
            max_attempts=3, retry_delay_base=0,
        ))
    assert result.success and result.local_path.read_bytes() == good
    assert hits == ["/seg.ts", "/seg.ts"]
    assert not list((tmp_path / "temp").iterdir())


async def test_corrupt_hls_second_failure_cleans_bad_stream_and_excludes_from_temp(tmp_path, monkeypatch):
    from types import SimpleNamespace
    from app.engine.events import EventBus
    from app.engine.task_manager import TaskManager

    bad_bytes = b"x" * 16384
    hls_dir = tmp_path / "temp" / "clip [xhBad1].hls"
    hls_dir.mkdir(parents=True)
    (hls_dir / hls._BAD_STREAM).write_bytes(bad_bytes)
    assert hls._media_dir_size(hls_dir) == 0

    env = SimpleNamespace(temp_dir=tmp_path / "temp", downloads_dir=tmp_path / "dl")
    manager = TaskManager(env, None, EventBus())
    assert manager._existing_temp_size(str(hls_dir)) == 0
    assert manager._hls_dir_has_segments(hls_dir) is False
    assert manager.list_temp_files() == []

    async def serve(request):
        if request.path.endswith(".m3u8"):
            return web.Response(text="#EXTM3U\n#EXTINF:4,\nseg.ts\n#EXT-X-ENDLIST\n")
        return web.Response(body=bad_bytes)

    async def always_corrupt(input_path, output_path, **kwargs):
        return False, "moov atom not found"

    app = web.Application()
    app.router.add_get("/{path:.*}", serve)
    monkeypatch.setattr(hls.shutil, "which", lambda _: "ffmpeg")
    monkeypatch.setattr(hls, "_remux_stream_to_mp4", always_corrupt)
    async with TestServer(app) as server, aiohttp.ClientSession() as session:
        result = await hls.download_hls_to_mp4(**hls_download_args(
            tmp_path, session=session, playlist_url=str(server.make_url("/stream.m3u8")),
            viewkey="xhBad2", max_attempts=3, retry_delay_base=0,
        ))
    assert not result.success and not result.retryable and result.temp_path is None and result.file_size == 0
    assert not (tmp_path / "temp" / "clip [xhBad2].hls").exists()


async def test_refresh_playlist_rejects_mp4_and_mp4_refresh_rejects_hls(tmp_path, monkeypatch):
    from app.parsers.video import VideoDetail
    from app.services import downloader

    async def serve(request):
        return web.Response(status=403)

    app = web.Application()
    app.router.add_get("/{path:.*}", serve)

    refresh_calls = {"hls": 0, "mp4": 0}

    async def fake_mp4_detail(*args, **kwargs):
        refresh_calls["hls"] += 1
        return VideoDetail(
            viewkey="xhFmt1",
            title="Fmt",
            page_url="https://xhamster.com/videos/fmt-xhFmt1",
            referer_url="https://xhamster.com/videos/fmt-xhFmt1",
            download_url="https://cdn.example/video.mp4",
            quality="720p",
            video_format="mp4",
        )

    async def fake_hls_detail(*args, **kwargs):
        refresh_calls["mp4"] += 1
        return VideoDetail(
            viewkey="xhFmt2",
            title="Fmt",
            page_url="https://xhamster.com/videos/fmt-xhFmt2",
            referer_url="https://xhamster.com/videos/fmt-xhFmt2",
            download_url="https://cdn.example/master.m3u8",
            quality="720p",
            video_format="hls",
        )

    monkeypatch.setattr(hls.shutil, "which", lambda _: "ffmpeg")
    monkeypatch.setattr(hls, "fetch_single_video_detail", fake_mp4_detail)
    monkeypatch.setattr(downloader, "fetch_single_video_detail", fake_hls_detail)

    async with TestServer(app) as server, aiohttp.ClientSession() as session:
        hls_url = str(server.make_url("/expired.m3u8"))
        hls_res = await hls.download_hls_to_mp4(**hls_download_args(
            tmp_path, session=session, playlist_url=hls_url, viewkey="xhFmt1",
            max_attempts=2, retry_delay_base=0,
        ))
        assert refresh_calls["hls"] >= 1
        assert not hls_res.success and hls_res.retryable and hls_res.download_url == hls_url

        mp4_url = str(server.make_url("/expired.mp4"))
        mp4_res = await downloader.download_mp4_with_resume(
            session=session,
            parse_ctx=TaskHttpContext(),
            selectors=SelectorSettings(),
            viewkey="xhFmt2",
            title="Fmt",
            download_url=mp4_url,
            page_url="https://xhamster.com/videos/fmt-xhFmt2",
            referer_url="https://xhamster.com/videos/fmt-xhFmt2",
            quality="720p",
            download_dir=tmp_path / "dl",
            temp_dir=tmp_path / "tmp",
            max_attempts=2,
            retry_delay_base=0,
            retry_delay_max=0,
        )
        assert refresh_calls["mp4"] >= 1
        assert not mp4_res.success and mp4_res.download_url == mp4_url
