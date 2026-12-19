"""YouTube through yt-dlp, behind the SOCKS guard (#362). The runner is faked."""

import asyncio
import hashlib
import json
from pathlib import Path

import httpx
import pytest

from src.core.errors import MediaReason, TransientMediaError
from src.worker.egress import DestinationGuard, GuardedTransport, blocked_networks
from src.worker.media_fetch import FileFailed, HoldBook, MediaFetcher, part_of, part_record_of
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
        out = Path(argv[argv.index("-o") + 1])
        body = self.bodies.get(argv[argv.index("-f") + 1])
        if body is not None:
            await asyncio.to_thread(_as_yt_dlp_writes, out, body, argv)
        return b""


def _as_yt_dlp_writes(out: Path, body: bytes, argv) -> None:
    """``--no-part`` writes the file; otherwise ``<out>.part``, continued, then renamed."""
    if "--no-part" in argv:
        out.write_bytes(body)
        return
    part = out.with_name(f"{out.name}.part")
    kept = part.stat().st_size if "--continue" in argv and part.exists() else 0
    with part.open("ab" if kept else "wb") as f:
        f.write(body[kept:])
    part.replace(out)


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


# Resuming (#371, Finding 2).

VIDEO = b"v" * 5000  # format 248 announces exactly 5000 bytes


async def test_every_delivery_runs_dash_j_again_and_never_reuses_an_old_info_json(tmp_path):
    """googlevideo URLs expire (``expire=``, about 6 h): a redelivery re-resolves."""
    (tmp_path / "youtube-info.json").write_text(json.dumps({"id": "stale"}))
    runner = FakeYtDlp()

    plan = await youtube_plan(_fetcher(tmp_path), SOURCE, tmp_path, runner=runner)

    assert ["-J" in argv for argv in runner.calls] == [True]
    assert json.loads(plan.info_path.read_text())["id"] == "dQw4w9WgXcQ"


async def _plan(tmp_path, fetcher=None):
    return await youtube_plan(fetcher or _fetcher(tmp_path), SOURCE, tmp_path, runner=FakeYtDlp())


def _kept_part(dest, data=VIDEO[:1200], **record):
    part_of(dest).write_bytes(data)
    part_record_of(dest).write_text(
        json.dumps(
            {
                "url": f"{SOURCE.url}#format=248",
                "format_id": "248",
                "filesize": 5000,
                **record,
            }
        )
    )


async def test_a_part_of_the_same_format_and_size_is_continued(tmp_path):
    fetcher = _fetcher(tmp_path)
    plan = await _plan(tmp_path, fetcher)
    dest = tmp_path / "video"
    _kept_part(dest)
    runner = FakeYtDlp(bodies={"248": VIDEO})

    got = await youtube_download(fetcher, SOURCE, plan, plan.video, dest, runner=runner)

    argv = runner.calls[-1]
    assert "--continue" in argv and "--part" in argv and "--no-part" not in argv
    assert got.sha256 == hashlib.sha256(VIDEO).hexdigest()
    assert not part_record_of(dest).exists()


@pytest.mark.parametrize(
    "record", [{"format_id": "247"}, {"filesize": 4999}], ids=["format", "size"]
)
async def test_a_part_of_another_format_or_size_is_dropped(tmp_path, record):
    fetcher = _fetcher(tmp_path)
    plan = await _plan(tmp_path, fetcher)
    dest = tmp_path / "video"
    _kept_part(dest, data=b"\xff" * 1200, **record)
    runner = FakeYtDlp(bodies={"248": VIDEO})

    got = await youtube_download(fetcher, SOURCE, plan, plan.video, dest, runner=runner)

    assert got.sha256 == hashlib.sha256(VIDEO).hexdigest()


async def test_a_format_announced_only_approximately_is_never_continued(tmp_path):
    """``filesize_approx`` is no validator: the audio format here has only that."""
    fetcher = _fetcher(tmp_path)
    plan = await _plan(tmp_path, fetcher)
    dest = tmp_path / "audio"
    part_of(dest).write_bytes(b"\xff" * 100)
    runner = FakeYtDlp(bodies={"251": b"opus-bytes"})

    got = await youtube_download(fetcher, SOURCE, plan, plan.audio, dest, runner=runner)

    assert "--no-part" in runner.calls[-1]
    assert not part_of(dest).exists()
    assert got.sha256 == hashlib.sha256(b"opus-bytes").hexdigest()


async def test_the_watcher_sees_the_part_file(tmp_path):
    """With ``--part`` the file grows as ``<dest>.part``: the ceiling must still hold."""
    fetcher = _fetcher(tmp_path, max_bytes=6000)
    plan = await _plan(tmp_path, fetcher)
    dest = tmp_path / "video"

    async def runaway(argv, **kwargs):
        await asyncio.to_thread(part_of(dest).write_bytes, b"x" * 7000)
        await asyncio.sleep(30)
        return b""

    with pytest.raises(FileFailed) as caught:
        await youtube_download(
            fetcher, SOURCE, plan, plan.video, dest, runner=runaway, poll_seconds=0.01
        )

    assert caught.value.reason == MediaReason.MEDIA_TOO_LARGE
    assert not part_of(dest).exists()
    assert not part_record_of(dest).exists()


async def test_a_stopped_download_keeps_its_part(tmp_path):
    fetcher = _fetcher(tmp_path)
    plan = await _plan(tmp_path, fetcher)
    dest = tmp_path / "video"
    started = asyncio.Event()

    async def stopped(argv, **kwargs):
        await asyncio.to_thread(part_of(dest).write_bytes, VIDEO[:1200])
        started.set()
        await asyncio.sleep(30)
        return b""

    task = asyncio.create_task(
        youtube_download(fetcher, SOURCE, plan, plan.video, dest, runner=stopped, poll_seconds=0.01)
    )
    await started.wait()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task

    assert part_of(dest).read_bytes() == VIDEO[:1200]
    record = json.loads(part_record_of(dest).read_text())
    assert (record["format_id"], record["filesize"]) == ("248", 5000)


async def test_room_is_asked_for_what_the_part_lacks(tmp_path, monkeypatch):
    fetcher = _fetcher(tmp_path)
    plan = await _plan(tmp_path, fetcher)
    dest = tmp_path / "video"
    _kept_part(dest)
    asked = []
    real_room = fetcher.room

    def room(directory, needed):
        asked.append(needed)
        return real_room(directory, needed)

    monkeypatch.setattr(fetcher, "room", room)

    await youtube_download(
        fetcher, SOURCE, plan, plan.video, dest, runner=FakeYtDlp(bodies={"248": VIDEO})
    )

    assert asked == [5000 - 1200]


async def test_a_finished_format_is_reused_on_redelivery(tmp_path):
    fetcher = _fetcher(tmp_path)
    plan = await _plan(tmp_path, fetcher)
    dest = tmp_path / "video"
    first = await youtube_download(
        fetcher, SOURCE, plan, plan.video, dest, runner=FakeYtDlp(bodies={"248": VIDEO})
    )
    refuses = FakeYtDlp(error="must not run")

    again = await youtube_download(fetcher, SOURCE, plan, plan.video, dest, runner=refuses)

    assert again == first
    assert refuses.calls == []
