"""YouTube through yt-dlp, behind the SOCKS guard (#362). The runner is faked."""

import asyncio
import hashlib
import json
from pathlib import Path

import httpx
import pytest

from src.core.errors import MediaReason, TransientMediaError
from src.worker.egress import DestinationGuard, GuardedTransport, blocked_networks
from src.worker.media_fetch import FileFailed, HoldBook, MediaFetcher
from src.worker.media_plan import YouTube
from src.worker.media_tools import ToolError
from src.worker.media_youtube import youtube_download, youtube_plan
from src.worker.pacing import HostPacer

SOURCE = YouTube(video_id="dQw4w9WgXcQ", url="https://www.youtube.com/watch?v=dQw4w9WgXcQ")
INFO = {
    "id": "dQw4w9WgXcQ",
    "requested_formats": [
        {"format_id": "248", "ext": "webm", "vcodec": "vp9", "acodec": "none", "filesize": 5000},
        {
            "format_id": "251",
            "ext": "webm",
            "vcodec": "none",
            "acodec": "opus",
            "filesize_approx": 900,
        },
    ],
}


async def _public(host, port):
    return ["93.184.216.34"]


def _fetcher(tmp_path, *, max_bytes=1_000_000):
    guard = DestinationGuard(blocked=blocked_networks(None), resolve=_public)
    client = httpx.AsyncClient(
        transport=GuardedTransport(
            httpx.MockTransport(lambda r: httpx.Response(500)), blocked=(), resolve=_public
        )
    )
    return MediaFetcher(
        client=client,
        pacer=HostPacer(0.0),
        holds=HoldBook(tmp_path / "holds"),
        guard=guard,
        max_bytes=max_bytes,
        disk_reserve_bytes=0,
        stop=asyncio.Event(),
    )


class FakeYtDlp:
    """Answers -J with ``info``, and a download by writing ``bodies[format_id]``."""

    def __init__(self, info=None, bodies=None, error=None):
        self.info = info if info is not None else INFO
        self.bodies = bodies or {}
        self.error = error
        self.calls = []

    async def __call__(self, argv, **kwargs):
        self.calls.append(argv)
        if self.error is not None:
            raise ToolError(self.error)
        if "-J" in argv:
            return json.dumps(self.info).encode()
        out = argv[argv.index("-o") + 1]
        body = self.bodies.get(argv[argv.index("-f") + 1])
        if body is not None:
            await asyncio.to_thread(Path(out).write_bytes, body)
        return b""


async def test_the_plan_names_the_video_and_audio_formats(tmp_path):
    runner = FakeYtDlp()

    plan = await youtube_plan(_fetcher(tmp_path), SOURCE, tmp_path, runner=runner)

    assert plan.video.format_id == "248" and plan.video.vcodec == "vp9"
    assert plan.audio.format_id == "251" and plan.audio.acodec == "opus"
    assert plan.audio.size == 900
    assert json.loads(plan.info_path.read_text())["id"] == "dQw4w9WgXcQ"


async def test_yt_dlp_sees_only_the_canonical_url_and_the_guard(tmp_path):
    runner = FakeYtDlp()

    await youtube_plan(_fetcher(tmp_path), SOURCE, tmp_path, runner=runner)

    argv = runner.calls[0]
    assert argv[-1] == SOURCE.url
    proxy = argv[argv.index("--proxy") + 1]
    assert proxy.startswith("socks5h://127.0.0.1:")
    assert "--ignore-config" in argv and "--no-playlist" in argv


async def test_a_single_muxed_format_is_the_plan(tmp_path):
    info = {"id": "x", "format_id": "18", "ext": "mp4", "vcodec": "avc1", "acodec": "mp4a"}

    plan = await youtube_plan(_fetcher(tmp_path), SOURCE, tmp_path, runner=FakeYtDlp(info=info))

    assert plan.video is None and plan.audio is None
    assert plan.single.format_id == "18"


async def test_a_bot_challenge_is_extractor_failed(tmp_path):
    runner = FakeYtDlp(error="ERROR: [youtube] x: Sign in to confirm you're not a bot")

    with pytest.raises(FileFailed) as caught:
        await youtube_plan(_fetcher(tmp_path), SOURCE, tmp_path, runner=runner)

    assert caught.value.reason == MediaReason.EXTRACTOR_FAILED
    assert "not a bot" in str(caught.value)


async def test_a_429_from_youtube_is_transient(tmp_path):
    runner = FakeYtDlp(error="ERROR: unable to download: HTTP Error 429: Too Many Requests")

    with pytest.raises(TransientMediaError):
        await youtube_plan(_fetcher(tmp_path), SOURCE, tmp_path, runner=runner)


async def test_a_download_is_hashed_and_named_by_its_format(tmp_path):
    runner = FakeYtDlp(bodies={"251": b"opus-bytes"})
    fetcher = _fetcher(tmp_path)
    plan = await youtube_plan(fetcher, SOURCE, tmp_path, runner=runner)

    got = await youtube_download(
        fetcher, SOURCE, plan, plan.audio, tmp_path / "a.webm", runner=runner
    )

    assert got.sha256 == hashlib.sha256(b"opus-bytes").hexdigest()
    assert got.size_bytes == len(b"opus-bytes")
    assert got.url == f"{SOURCE.url}#format=251"
    argv = runner.calls[-1]
    assert argv[argv.index("--load-info-json") + 1] == str(plan.info_path)
    assert argv[argv.index("--max-filesize") + 1] == "1000000"


async def test_an_announced_format_over_the_ceiling_is_never_downloaded(tmp_path):
    runner = FakeYtDlp(bodies={"248": b"x"})
    fetcher = _fetcher(tmp_path, max_bytes=1000)
    plan = await youtube_plan(fetcher, SOURCE, tmp_path, runner=runner)

    with pytest.raises(FileFailed) as caught:
        await youtube_download(fetcher, SOURCE, plan, plan.video, tmp_path / "v", runner=runner)

    assert caught.value.reason == MediaReason.MEDIA_TOO_LARGE
    assert len(runner.calls) == 1


async def test_a_download_yt_dlp_skipped_for_size_is_too_large(tmp_path):
    """yt-dlp exits 0 and writes nothing when --max-filesize refuses."""
    runner = FakeYtDlp(
        info={
            **INFO,
            "requested_formats": [
                {"format_id": "248", "ext": "webm", "vcodec": "vp9", "acodec": "none"},
                {"format_id": "251", "ext": "webm", "vcodec": "none", "acodec": "opus"},
            ],
        }
    )
    fetcher = _fetcher(tmp_path)
    plan = await youtube_plan(fetcher, SOURCE, tmp_path, runner=runner)

    with pytest.raises(FileFailed) as caught:
        await youtube_download(fetcher, SOURCE, plan, plan.video, tmp_path / "v", runner=runner)

    assert caught.value.reason == MediaReason.MEDIA_TOO_LARGE


async def test_a_download_growing_past_the_ceiling_is_killed(tmp_path):
    fetcher = _fetcher(tmp_path, max_bytes=100)
    plan = await youtube_plan(
        fetcher,
        SOURCE,
        tmp_path,
        runner=FakeYtDlp(
            info={
                **INFO,
                "requested_formats": [
                    {"format_id": "248", "ext": "webm", "vcodec": "vp9", "acodec": "none"},
                    {"format_id": "251", "ext": "webm", "vcodec": "none", "acodec": "opus"},
                ],
            }
        ),
    )
    dest = tmp_path / "v"

    async def slow(argv, **kwargs):
        await asyncio.to_thread(dest.write_bytes, b"x" * 500)
        await asyncio.sleep(30)
        return b""

    with pytest.raises(FileFailed) as caught:
        await youtube_download(
            fetcher, SOURCE, plan, plan.video, dest, runner=slow, poll_seconds=0.01
        )

    assert caught.value.reason == MediaReason.MEDIA_TOO_LARGE
    assert not dest.exists()


async def test_a_cancel_during_the_oversize_teardown_still_cancels(tmp_path):
    """CR 3: the deadline or a stop landing while yt-dlp is being killed must win."""
    fetcher = _fetcher(tmp_path, max_bytes=100)
    unsized = {
        **INFO,
        "requested_formats": [
            {"format_id": "248", "ext": "webm", "vcodec": "vp9", "acodec": "none"},
            {"format_id": "251", "ext": "webm", "vcodec": "none", "acodec": "opus"},
        ],
    }
    plan = await youtube_plan(fetcher, SOURCE, tmp_path, runner=FakeYtDlp(info=unsized))
    dest = tmp_path / "v"
    tearing_down = asyncio.Event()

    async def slow_to_die(argv, **kwargs):
        await asyncio.to_thread(dest.write_bytes, b"x" * 500)
        try:
            await asyncio.sleep(30)
        except asyncio.CancelledError:
            tearing_down.set()
            await asyncio.sleep(0.3)  # a slow kill
            raise
        return b""

    task = asyncio.create_task(
        youtube_download(
            fetcher, SOURCE, plan, plan.video, dest, runner=slow_to_die, poll_seconds=0.01
        )
    )
    await tearing_down.wait()
    task.cancel()

    with pytest.raises(asyncio.CancelledError):
        await task
