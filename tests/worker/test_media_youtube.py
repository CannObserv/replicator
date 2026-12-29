"""YouTube through yt-dlp, behind the SOCKS guard (#362). The runner is faked."""

import asyncio
import hashlib
import json
from datetime import UTC, datetime
from pathlib import Path

import httpx
import pytest

from src.core.errors import MediaReason, TransientMediaError
from src.worker import media_youtube
from src.worker.egress import DestinationGuard, GuardedTransport, blocked_networks
from src.worker.holds import HoldBook
from src.worker.media_fetch import FileFailed, MediaFetcher, part_of, part_record_of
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


# What yt-dlp 2026.12.12 prints for each (#384): the playability reason, then its hint.
_HINT = (
    ". Use --cookies-from-browser or --cookies for the authentication. See  "
    "https://github.com/yt-dlp/yt-dlp/wiki/FAQ#how-do-i-pass-cookies-to-yt-dlp  "
    "for how to manually pass cookies"
)
BOT_ASCII = f"ERROR: [youtube] x: Sign in to confirm you're not a bot{_HINT}"
BOT_CURLY = f"ERROR: [youtube] x: Sign in to confirm you\u2019re not a bot{_HINT}"
CAPTCHA = (
    "ERROR: [youtube] x: Video unavailable. "
    "YouTube is requiring a captcha challenge before playback"
)
RATE_LIMITED = (
    "ERROR: [youtube] x: This content isn't available, try again later. The current session "
    "has been rate-limited by YouTube for up to an hour. It is recommended to use `-t sleep`"
)
HTTP_429 = "ERROR: unable to download: HTTP Error 429: Too Many Requests"
AGE = f"ERROR: [youtube] x: Sign in to confirm your age. This video may be inappropriate{_HINT}"


@pytest.mark.parametrize(
    "stderr",
    [BOT_ASCII, BOT_CURLY, CAPTCHA],
    ids=["bot-ascii", "bot-curly", "captcha"],
)
async def test_a_challenge_holds_youtube_until_an_operator_clears_it(tmp_path, stderr):
    with pytest.raises(FileFailed) as caught:
        await youtube_plan(_fetcher(tmp_path), SOURCE, tmp_path, runner=FakeYtDlp(error=stderr))

    assert caught.value.reason == MediaReason.ORIGIN_REFUSED
    assert caught.value.status_code is None
    hold = HoldBook(tmp_path / "holds").held("www.youtube.com")
    assert hold is not None and hold.status == 0
    assert SOURCE.url in hold.detail
    assert hold.expires_at is None
    assert "an operator clears it" in str(caught.value)


@pytest.mark.parametrize(
    ("stderr", "status"), [(RATE_LIMITED, 0), (HTTP_429, 429)], ids=["rate-limited", "http-429"]
)
async def test_a_rate_limit_holds_youtube_for_a_set_time(tmp_path, stderr, status):
    """yt-dlp passes no ``Retry-After`` on, so the hour is all there is to go by (#446)."""
    with pytest.raises(FileFailed) as caught:
        await youtube_plan(_fetcher(tmp_path), SOURCE, tmp_path, runner=FakeYtDlp(error=stderr))

    assert caught.value.reason == MediaReason.ORIGIN_REFUSED
    hold = HoldBook(tmp_path / "holds").held("www.youtube.com")
    assert hold.status == status
    left = (hold.expires_at - datetime.now(UTC)).total_seconds()
    assert 3540 < left <= 3600


async def test_the_end_of_a_hold_comes_before_yt_dlps_text(tmp_path):
    """A fact's ``detail`` is cut at 500 characters, and yt-dlp's stderr tail is long."""
    stderr = f"{'WARNING: noise. ' * 100}\n{RATE_LIMITED}"

    with pytest.raises(FileFailed) as caught:
        await youtube_plan(_fetcher(tmp_path), SOURCE, tmp_path, runner=FakeYtDlp(error=stderr))

    assert "ask again after that" in str(caught.value)[:500]


@pytest.mark.parametrize("rate_limit", [RATE_LIMITED, HTTP_429])
async def test_a_challenge_beside_a_rate_limit_still_waits_for_an_operator(tmp_path, rate_limit):
    """Whichever is printed first: only the challenge says this host is refused."""
    for n, stderr in enumerate((f"{rate_limit}\n{BOT_ASCII}", f"{CAPTCHA}\n{rate_limit}")):
        directory = tmp_path / str(n)
        directory.mkdir()
        with pytest.raises(FileFailed):
            await youtube_plan(
                _fetcher(directory), SOURCE, directory, runner=FakeYtDlp(error=stderr)
            )

        assert HoldBook(directory / "holds").held("www.youtube.com").expires_at is None


async def test_a_429_holds_youtube_with_its_status(tmp_path):
    """CR 4: a 429's status is known, so the hold and the fact both carry it."""
    with pytest.raises(FileFailed) as caught:
        await youtube_plan(_fetcher(tmp_path), SOURCE, tmp_path, runner=FakeYtDlp(error=HTTP_429))

    assert caught.value.reason == MediaReason.ORIGIN_REFUSED
    assert caught.value.status_code == 429
    hold = HoldBook(tmp_path / "holds").held("www.youtube.com")
    assert hold is not None and hold.status == 429
    assert SOURCE.url in hold.detail


async def test_the_hold_records_which_marker_stopped_youtube(tmp_path):
    with pytest.raises(FileFailed):
        await youtube_plan(_fetcher(tmp_path), SOURCE, tmp_path, runner=FakeYtDlp(error=BOT_CURLY))

    assert "not a bot" in HoldBook(tmp_path / "holds").held("www.youtube.com").detail


@pytest.mark.parametrize(
    "stderr",
    [AGE, "ERROR: [youtube] x: Video unavailable. This video has been removed by the uploader",
     "ERROR: unable to download video data: HTTP Error 403: Forbidden"],
    ids=["age", "removed", "http-403"],
)  # fmt: skip
async def test_a_per_video_failure_is_extractor_failed_and_holds_nothing(tmp_path, stderr):
    """The age prompt shares the bot challenge's "Sign in to confirm" prefix: never a hold."""
    with pytest.raises(FileFailed) as caught:
        await youtube_plan(_fetcher(tmp_path), SOURCE, tmp_path, runner=FakeYtDlp(error=stderr))

    assert caught.value.reason == MediaReason.EXTRACTOR_FAILED
    assert HoldBook(tmp_path / "holds").held("www.youtube.com") is None


async def test_a_transient_warning_ahead_of_a_bot_challenge_still_holds(tmp_path):
    """The stderr tail can carry a retried 5xx before the final ERROR line."""
    stderr = f"WARNING: HTTP Error 503: Service Unavailable. Retrying (1/3)...\n{BOT_ASCII}"

    with pytest.raises(FileFailed) as caught:
        await youtube_plan(_fetcher(tmp_path), SOURCE, tmp_path, runner=FakeYtDlp(error=stderr))

    assert caught.value.reason == MediaReason.ORIGIN_REFUSED


async def test_a_503_from_youtube_is_transient_and_holds_nothing(tmp_path):
    runner = FakeYtDlp(error="ERROR: unable to download: HTTP Error 503: Service Unavailable")

    with pytest.raises(TransientMediaError):
        await youtube_plan(_fetcher(tmp_path), SOURCE, tmp_path, runner=runner)

    assert HoldBook(tmp_path / "holds").held("www.youtube.com") is None


async def test_held_youtube_refuses_the_plan_before_yt_dlp_runs(tmp_path):
    """#384's done-when: a held YouTube stops the next command before any yt-dlp run."""
    HoldBook(tmp_path / "holds").hold(
        "www.youtube.com", status=0, detail="yt-dlp reported 'not a bot' for an earlier one"
    )
    runner = FakeYtDlp()

    with pytest.raises(FileFailed) as caught:
        await youtube_plan(_fetcher(tmp_path), SOURCE, tmp_path, runner=runner)

    assert caught.value.reason == MediaReason.ORIGIN_REFUSED
    assert "not a bot" in str(caught.value)
    assert runner.calls == []


async def test_a_hold_one_command_sets_stops_the_other_s_next_yt_dlp_run(tmp_path):
    """At N > 1: a plan already made downloads nothing once another command held YouTube."""
    fetcher = _fetcher(tmp_path)
    runner = FakeYtDlp(bodies={"251": b"opus-bytes"})
    plan = await youtube_plan(fetcher, SOURCE, tmp_path, runner=runner)
    other = YouTube(video_id="aaaaaaaaaaa", url="https://www.youtube.com/watch?v=aaaaaaaaaaa")
    with pytest.raises(FileFailed):
        await youtube_plan(fetcher, other, tmp_path, runner=FakeYtDlp(error=BOT_ASCII))
    calls = len(runner.calls)

    with pytest.raises(FileFailed) as caught:
        await youtube_download(
            fetcher, SOURCE, plan, plan.audio, tmp_path / "a.webm", runner=runner
        )

    assert caught.value.reason == MediaReason.ORIGIN_REFUSED
    assert len(runner.calls) == calls


async def test_a_kept_whole_file_is_reused_while_youtube_is_held(tmp_path):
    """A kept file makes no request, so the hold has nothing to stop."""
    fetcher = _fetcher(tmp_path)
    runner = FakeYtDlp(bodies={"251": b"opus-bytes"})
    plan = await youtube_plan(fetcher, SOURCE, tmp_path, runner=runner)
    await youtube_download(fetcher, SOURCE, plan, plan.audio, tmp_path / "a.webm", runner=runner)
    HoldBook(tmp_path / "holds").hold("www.youtube.com", status=0, detail="earlier")
    calls = len(runner.calls)

    got = await youtube_download(
        fetcher, SOURCE, plan, plan.audio, tmp_path / "a.webm", runner=runner
    )

    assert got.sha256 == hashlib.sha256(b"opus-bytes").hexdigest()
    assert len(runner.calls) == calls


async def test_a_429_during_a_download_holds_youtube(tmp_path):
    fetcher = _fetcher(tmp_path)
    plan = await youtube_plan(fetcher, SOURCE, tmp_path, runner=FakeYtDlp())

    with pytest.raises(FileFailed) as caught:
        await youtube_download(
            fetcher, SOURCE, plan, plan.audio, tmp_path / "a.webm",
            runner=FakeYtDlp(error=HTTP_429),
        )  # fmt: skip

    assert caught.value.reason == MediaReason.ORIGIN_REFUSED
    hold = HoldBook(tmp_path / "holds").held("www.youtube.com")
    assert hold is not None and f"{SOURCE.url}#format=251" in hold.detail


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


async def test_the_hold_is_read_under_the_key_it_is_written_under(tmp_path):
    """CR 2: a source on another YouTube host is still refused by the one hold."""
    HoldBook(tmp_path / "holds").hold("www.youtube.com", status=0, detail="earlier")
    elsewhere = YouTube(video_id="dQw4w9WgXcQ", url="https://m.youtube.com/watch?v=dQw4w9WgXcQ")
    runner = FakeYtDlp()

    with pytest.raises(FileFailed) as caught:
        await youtube_plan(_fetcher(tmp_path), elsewhere, tmp_path, runner=runner)

    assert caught.value.reason == MediaReason.ORIGIN_REFUSED
    assert runner.calls == []


async def test_a_guard_refusal_beside_a_bot_challenge_holds_nothing(tmp_path, monkeypatch):
    """CR 3: a connection the guard refused says nothing about YouTube."""

    class RefusingGuard:
        host, port, refusal = "127.0.0.1", 1080, "10.0.0.1 is a refused address"

        def __init__(self, guard):
            pass

        async def __aenter__(self):
            return self

        async def __aexit__(self, *exc):
            return False

    monkeypatch.setattr(media_youtube, "SocksGuard", RefusingGuard)

    with pytest.raises(FileFailed) as caught:
        await youtube_plan(_fetcher(tmp_path), SOURCE, tmp_path, runner=FakeYtDlp(error=BOT_ASCII))

    assert caught.value.reason == MediaReason.DESTINATION_REFUSED
    assert HoldBook(tmp_path / "holds").held("www.youtube.com") is None
