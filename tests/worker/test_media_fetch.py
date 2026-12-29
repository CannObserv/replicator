"""The media fetch layer (#362): guarded downloads to disk, Invintus, holds and pacing.

Every origin is an ``httpx.MockTransport`` behind the real ``GuardedTransport``, so the
destination guard runs exactly as in production; the resolver is faked.
"""

import asyncio
import hashlib
import json
import time
from datetime import UTC, datetime, timedelta
from email.utils import format_datetime
from pathlib import Path
from urllib.parse import urlsplit

import httpx
import pytest

from src.core.errors import MediaReason, PermanentMediaError, TransientMediaError
from src.worker import media_fetch, pacing
from src.worker.egress import DestinationGuard, GuardedTransport, blocked_networks
from src.worker.holds import HoldBook
from src.worker.media_fetch import (
    INVINTUS_API_URL,
    INVINTUS_EMBEDDER_KEY,
    INVINTUS_SEARCH_URL,
    USER_AGENT,
    FileFailed,
    MediaFetcher,
    hash_of_thumbnail,
    part_of,
    part_record_of,
)
from src.worker.media_plan import Invintus
from src.worker.pacing import HostPacer
from tests.worker.conftest import Clock

PUBLIC = "93.184.216.34"


async def _public(host, port):
    return [PUBLIC]


def _fetcher(
    tmp_path, handler, *, max_bytes=1_000_000, reserve=0, sleeps=None, pacer=None, resolve=_public
):
    transport = GuardedTransport(
        httpx.MockTransport(handler), blocked=blocked_networks(None), resolve=resolve
    )
    client = httpx.AsyncClient(transport=transport, follow_redirects=False)
    recorded = sleeps if sleeps is not None else []
    # The pacer's clock moves by what the fetcher sleeps, so a wait slept is a wait spent.
    clock = Clock()

    async def sleep(seconds):
        recorded.append(seconds)
        clock.advance(seconds)

    return MediaFetcher(
        client=client,
        pacer=pacer or HostPacer(0.0, clock=clock),
        holds=HoldBook(tmp_path / "holds"),
        guard=DestinationGuard(blocked=blocked_networks(None), resolve=resolve),
        max_bytes=max_bytes,
        disk_reserve_bytes=reserve,
        stop=asyncio.Event(),
        sleep=sleep,
        retry_delays=(0.0, 0.0),
    )


def _failed(exc_info):
    error = exc_info.value
    assert isinstance(error, FileFailed)
    return error


# Downloads.


async def test_a_download_streams_to_disk_with_its_digest(tmp_path):
    body = b"ID3" + b"\x00" * 5000
    seen = {}

    def handler(request):
        seen["ua"] = request.headers["user-agent"]
        return httpx.Response(200, content=body, headers={"content-type": "audio/mpeg"})

    got = await _fetcher(tmp_path, handler).download(
        "https://m-download.invintus.com/9375922947/abc_audio.mp3", tmp_path / "a.mp3"
    )

    assert got.sha256 == hashlib.sha256(body).hexdigest()
    assert got.size_bytes == len(body)
    assert (tmp_path / "a.mp3").read_bytes() == body
    assert got.url == "https://m-download.invintus.com/9375922947/abc_audio.mp3"
    assert seen["ua"] == USER_AGENT == "co-replicator/1.0"


async def test_an_announced_size_over_the_ceiling_is_refused_before_the_body(tmp_path):
    def handler(request):
        return httpx.Response(200, content=b"x" * 10, headers={"content-length": "2000000"})

    with pytest.raises(FileFailed) as caught:
        await _fetcher(tmp_path, handler).download("https://example.org/a.mp4", tmp_path / "a")

    assert _failed(caught).reason == MediaReason.MEDIA_TOO_LARGE
    assert not (tmp_path / "a").exists()


async def test_an_unannounced_body_over_the_ceiling_is_abandoned_mid_stream(tmp_path):
    async def chunks():
        for _ in range(30):
            yield b"x" * 100_000

    def handler(request):
        return httpx.Response(200, content=chunks())

    with pytest.raises(FileFailed) as caught:
        await _fetcher(tmp_path, handler).download("https://example.org/a.mp4", tmp_path / "a")

    assert _failed(caught).reason == MediaReason.MEDIA_TOO_LARGE
    assert not (tmp_path / "a").exists()


async def test_too_little_scratch_is_transient(tmp_path):
    """Nothing closes: the command waits for room."""

    def handler(request):
        return httpx.Response(200, content=b"x", headers={"content-length": "100"})

    fetcher = _fetcher(tmp_path, handler, max_bytes=10**15, reserve=10**15)
    with pytest.raises(TransientMediaError, match="scratch"):
        await fetcher.download("https://example.org/a.mp4", tmp_path / "a")


async def test_html_is_refused_when_a_file_was_expected(tmp_path):
    """A page is a platform no extractor here serves."""

    def handler(request):
        return httpx.Response(
            200, content=b"<html>", headers={"content-type": "text/html; charset=utf-8"}
        )

    with pytest.raises(FileFailed) as caught:
        await _fetcher(tmp_path, handler).download(
            "https://example.org/page", tmp_path / "a", refuse_html=True
        )

    assert _failed(caught).reason == MediaReason.UNSUPPORTED_SOURCE


async def test_a_404_is_http_status_with_its_code(tmp_path):
    with pytest.raises(FileFailed) as caught:
        await _fetcher(tmp_path, lambda r: httpx.Response(404)).download(
            "https://example.org/a.mp3", tmp_path / "a"
        )

    failed = _failed(caught)
    assert failed.reason == MediaReason.HTTP_STATUS
    assert failed.status_code == 404


async def test_a_5xx_is_retried_then_transient(tmp_path):
    calls = []

    def handler(request):
        calls.append(1)
        return httpx.Response(502)

    with pytest.raises(TransientMediaError):
        await _fetcher(tmp_path, handler).download("https://example.org/a.mp3", tmp_path / "a")

    assert len(calls) == 3


async def test_a_5xx_that_clears_is_retried_to_success(tmp_path):
    answers = [httpx.Response(500), httpx.Response(200, content=b"ok")]

    got = await _fetcher(tmp_path, lambda r: answers.pop(0)).download(
        "https://example.org/a.mp3", tmp_path / "a"
    )

    assert got.size_bytes == 2


async def test_a_refused_destination_is_destination_refused(tmp_path):
    async def private(host, port):
        return ["10.0.0.5"]

    fetcher = _fetcher(tmp_path, lambda r: httpx.Response(200), resolve=private)
    with pytest.raises(FileFailed) as caught:
        await fetcher.download("https://intranet.example/a.mp3", tmp_path / "a")

    assert _failed(caught).reason == MediaReason.DESTINATION_REFUSED


async def test_redirects_are_followed_hop_by_hop(tmp_path):
    def handler(request):
        if request.url.host == "example.org":
            return httpx.Response(302, headers={"location": "https://cdn.example.net/a.mp3"})
        return httpx.Response(200, content=b"bytes")

    got = await _fetcher(tmp_path, handler).download("https://example.org/a.mp3", tmp_path / "a")

    assert got.url == "https://cdn.example.net/a.mp3"


async def test_a_redirect_to_a_non_http_scheme_is_refused(tmp_path):
    def handler(request):
        return httpx.Response(302, headers={"location": "file:///etc/passwd"})

    with pytest.raises(FileFailed) as caught:
        await _fetcher(tmp_path, handler).download("https://example.org/a.mp3", tmp_path / "a")

    assert _failed(caught).reason == MediaReason.NOT_FETCHABLE


# Invintus politeness (archiver#410 §7).


@pytest.mark.parametrize("status", [429, 503])
async def test_an_invintus_429_or_503_holds_the_host_and_refuses(tmp_path, status):
    calls = []

    def handler(request):
        calls.append(1)
        return httpx.Response(status)

    fetcher = _fetcher(tmp_path, handler)
    with pytest.raises(FileFailed) as caught:
        await fetcher.download("https://m-download.invintus.com/1/a.mp4", tmp_path / "a")

    failed = _failed(caught)
    assert failed.reason == MediaReason.ORIGIN_REFUSED
    assert failed.status_code == status
    # Stopped at the first: no retry.
    assert len(calls) == 1
    hold = HoldBook(tmp_path / "holds").held("m-download.invintus.com")
    assert hold.status == status
    # The issuer has to know when to send it again (#446).
    assert hold.expires_at is not None
    assert "m-download.invintus.com is held until 20" in str(caught.value)
    assert "ask again after that" in str(caught.value)


@pytest.mark.parametrize("form", ["seconds", "date"])
async def test_an_invintus_hold_lasts_as_long_as_its_retry_after(tmp_path, form):
    """Both wire forms (RFC 9110 §10.2.3): media read only the digits before #446."""
    until = datetime.now(UTC) + timedelta(hours=3)
    header = "10800" if form == "seconds" else format_datetime(until, usegmt=True)

    with pytest.raises(FileFailed):
        await _fetcher(
            tmp_path, lambda r: httpx.Response(503, headers={"retry-after": header})
        ).download("https://m-download.invintus.com/1/a.mp4", tmp_path / "a")

    hold = HoldBook(tmp_path / "holds").held("m-download.invintus.com")
    assert abs((hold.expires_at - until).total_seconds()) < 60


async def test_a_timed_hold_lets_the_next_command_through_once_it_ends(tmp_path):
    past = datetime.now(UTC) - timedelta(hours=2)
    HoldBook(tmp_path / "holds", clock=lambda: past).hold(
        "m-download.invintus.com", status=429, detail="earlier", temporary=True
    )

    got = await _fetcher(tmp_path, lambda r: httpx.Response(200, content=b"x")).download(
        "https://m-download.invintus.com/1/a.mp4", tmp_path / "a"
    )

    assert got.size_bytes == 1


async def test_a_held_host_stops_the_next_command_without_a_request(tmp_path):
    """The issue's done-when: a held host shown to stop the next command."""
    HoldBook(tmp_path / "holds").hold("m-download.invintus.com", status=429, detail="earlier")

    def handler(request):
        raise AssertionError("a held host must get no request")

    with pytest.raises(FileFailed) as caught:
        await _fetcher(tmp_path, handler).download(
            "https://m-download.invintus.com/1/a.mp4", tmp_path / "a"
        )

    assert _failed(caught).reason == MediaReason.ORIGIN_REFUSED


def test_a_refusal_names_the_held_status(tmp_path):
    HoldBook(tmp_path / "holds").hold("m-download.invintus.com", status=429, detail="earlier")

    with pytest.raises(FileFailed) as caught:
        _fetcher(tmp_path, None).refuse_if_held("https://m-download.invintus.com/1/a.mp4")

    assert "(HTTP 429)" in str(caught.value)
    assert _failed(caught).status_code == 429


def test_a_hold_with_no_status_is_refused_by_its_detail(tmp_path):
    """A YouTube challenge has no HTTP status (#384): the refusal says what held it."""
    detail = "yt-dlp reported 'not a bot' for https://www.youtube.com/watch?v=x"
    HoldBook(tmp_path / "holds").hold("www.youtube.com", status=0, detail=detail)

    with pytest.raises(FileFailed) as caught:
        _fetcher(tmp_path, None).refuse_if_held("https://www.youtube.com/watch?v=y")

    assert detail in str(caught.value)
    assert "HTTP ?" not in str(caught.value)
    assert _failed(caught).reason == MediaReason.ORIGIN_REFUSED
    assert _failed(caught).status_code is None


async def test_a_hold_that_cannot_be_read_is_transient_and_sends_nothing(tmp_path):
    """As on fetch and capture (#390): raw, the error would dead-letter the recording."""
    (tmp_path / "holds").write_text("")

    def handler(request):
        raise AssertionError("an unreadable hold must not read as permission to ask")

    with pytest.raises(TransientMediaError, match="can't read the hold for example.org"):
        await _fetcher(tmp_path, handler).download("https://example.org/a", tmp_path / "a")


async def test_a_redirect_into_a_held_host_is_refused_before_the_hop(tmp_path):
    HoldBook(tmp_path / "holds").hold("m-download.invintus.com", status=503, detail="earlier")

    def handler(request):
        if request.url.host == "example.org":
            return httpx.Response(
                302, headers={"location": "https://m-download.invintus.com/1/a.mp4"}
            )
        raise AssertionError("a held host must get no request")

    with pytest.raises(FileFailed) as caught:
        await _fetcher(tmp_path, handler).download("https://example.org/a", tmp_path / "a")

    assert _failed(caught).reason == MediaReason.ORIGIN_REFUSED


async def test_a_429_elsewhere_escalates_the_pacer_and_is_transient(tmp_path):
    pacer = HostPacer(0.0)

    with pytest.raises(TransientMediaError):
        await _fetcher(tmp_path, lambda r: httpx.Response(429), pacer=pacer).download(
            "https://example.org/a.mp3", tmp_path / "a"
        )

    assert pacer.wait_seconds("https://example.org/b") > 0
    assert HoldBook(tmp_path / "holds").held("example.org") is None


@pytest.mark.parametrize("status", [429, 503])
@pytest.mark.parametrize("form", ["seconds", "date"])
async def test_a_long_retry_after_elsewhere_reaches_the_pacer(tmp_path, status, form):
    """45 minutes is past media's in-handler wait, so the command stays pending and the
    origin is asked once (#446). A 503 counts as a 429 does, as on fetch."""
    clock, asked = Clock(), []
    pacer = HostPacer(0.0, clock=clock)
    until = datetime.now(UTC) + timedelta(minutes=45)
    header = "2700" if form == "seconds" else format_datetime(until, usegmt=True)

    def handler(request):
        asked.append(1)
        return httpx.Response(status, headers={"retry-after": header})

    with pytest.raises(TransientMediaError, match="before the next request"):
        await _fetcher(tmp_path, handler, pacer=pacer).download(
            "https://example.org/a.mp3", tmp_path / "a"
        )

    assert len(asked) == 1
    assert 2640 < pacer.wait_seconds("https://example.org/b") <= 2700
    assert not (tmp_path / "holds").exists()


@pytest.mark.parametrize(("asked", "attempts"), [("2700", 2), ("400", 3)])
async def test_a_wait_the_retries_cannot_reach_ends_them_at_once(tmp_path, asked, attempts):
    """Sleeping through the rest would hold the media loop for nothing. One they can reach
    is still waited for, in-handler: the reclaim is hours away."""
    sleeps, answers = [], [httpx.Response(429, headers={"retry-after": asked})]
    clock = Clock()
    fetcher = _fetcher(
        tmp_path,
        lambda r: answers.pop() if answers else httpx.Response(200, content=b"x"),
        pacer=HostPacer(0.0, clock=clock),
    )
    fetcher._retry_delays = (30.0, 120.0)

    async def sleep(seconds):
        sleeps.append(seconds)
        clock.advance(seconds)

    fetcher._sleep = sleep
    fetching = fetcher.download("https://example.org/a.mp3", tmp_path / "a")

    if attempts == 2:
        with pytest.raises(TransientMediaError, match="before the next request"):
            await fetching
        assert sleeps == [30.0]
    else:
        assert (await fetching).size_bytes == 1
        assert sleeps == [30.0, 120.0, 250.0]


async def test_a_plain_server_error_does_not_slow_the_host(tmp_path):
    pacer = HostPacer(0.0)

    with pytest.raises(TransientMediaError):
        await _fetcher(tmp_path, lambda r: httpx.Response(502), pacer=pacer).download(
            "https://example.org/a.mp3", tmp_path / "a"
        )

    assert pacer.wait_seconds("https://example.org/b") == 0.0


async def test_invintus_requests_are_a_second_apart(tmp_path):
    """At most 1 request a second, whatever the fetch policy says (archiver#410 §7)."""
    sleeps = []
    fetcher = _fetcher(tmp_path, lambda r: httpx.Response(200, content=b"x"), sleeps=sleeps)

    await fetcher.download("https://m-download.invintus.com/1/a.mp3", tmp_path / "a")
    await fetcher.download("https://m-download.invintus.com/1/b.mp4", tmp_path / "b")

    assert sleeps and 0.9 < sum(sleeps) <= 1.0


# The Invintus lookup.


@pytest.mark.parametrize(
    ("thumbnail", "expected"),
    [
        ("https://cdn.invintus.com/9375922947/a1b2c3d4e5.jpg", "a1b2c3d4e5"),
        ("https://x.invintus.com/thumbs/a1b2-c3_d4.png?v=2", "a1b2-c3_d4"),
        ("", None),
        ("https://x.invintus.com/", None),
        ("https://x.invintus.com/../evil.jpg", None),
    ],
)
def test_the_thumbnail_names_the_hash(thumbnail, expected):
    assert hash_of_thumbnail(thumbnail) == expected


async def test_the_lookup_names_both_downloads(tmp_path):
    seen = {}

    def handler(request):
        seen["method"] = request.method
        seen["url"] = str(request.url)
        seen["body"] = json.loads(request.content)
        seen["headers"] = request.headers
        return httpx.Response(
            200,
            json={
                "data": {
                    "title": "x",
                    "eventStatus": "published",
                    "videoThumbnail": "https://cdn.invintus.com/1/h4sh.jpg",
                }
            },
        )

    media = await _fetcher(tmp_path, handler).resolve_invintus(
        Invintus(event_id="2024011234", client_id="9375922947")
    )

    assert seen["method"] == "POST"
    assert seen["url"] == INVINTUS_API_URL
    # Gate B's request, as CannObserv/cli scripts/gate_b.py sends it (#362 CR 15).
    assert seen["body"] == {"clientID": "9375922947", "eventID": "2024011234", "showStreams": True}
    assert seen["headers"]["authorization"] == "embedder"
    assert seen["headers"]["wsc-api-key"] == INVINTUS_EMBEDDER_KEY
    assert seen["headers"]["user-agent"] == "co-replicator/1.0"
    assert media.video_url == "https://m-download.invintus.com/9375922947/h4sh.mp4"
    assert media.audio_url == "https://m-download.invintus.com/9375922947/h4sh_audio.mp3"


async def test_an_api_403_holds_the_api_host_and_refuses_the_command(tmp_path):
    with pytest.raises(PermanentMediaError) as caught:
        await _fetcher(tmp_path, lambda r: httpx.Response(403)).resolve_invintus(
            Invintus(event_id="1", client_id="9375922947")
        )

    assert caught.value.reason == MediaReason.ORIGIN_REFUSED
    hold = HoldBook(tmp_path / "holds").held("api.v3.invintus.com")
    # A 403 is a refusal, not "later": an operator clears it (#446).
    assert (hold.status, hold.expires_at) == (403, None)


async def test_a_lookup_naming_no_download_is_extractor_failed(tmp_path):
    answer = {"data": {"eventStatus": "published"}}
    with pytest.raises(PermanentMediaError) as caught:
        await _fetcher(tmp_path, lambda r: httpx.Response(200, json=answer)).resolve_invintus(
            Invintus(event_id="1", client_id="9375922947")
        )

    assert caught.value.reason == MediaReason.EXTRACTOR_FAILED


async def test_an_event_not_yet_published_is_extractor_failed_naming_its_status(tmp_path):
    answer = {
        "data": {"eventStatus": "scheduled", "videoThumbnail": "https://cdn.invintus.com/1/h.jpg"}
    }
    with pytest.raises(PermanentMediaError, match="scheduled") as caught:
        await _fetcher(tmp_path, lambda r: httpx.Response(200, json=answer)).resolve_invintus(
            Invintus(event_id="1", client_id="9375922947")
        )

    assert caught.value.reason == MediaReason.EXTRACTOR_FAILED


async def test_a_named_audio_download_is_preferred_to_the_thumbnail_hash(tmp_path):
    answer = {
        "eventStatus": "published",
        "audioDownload": "https://m-download.invintus.com/9375922947/named_audio.mp3",
        "videoThumbnail": "https://cdn.invintus.com/1/h4sh.jpg",
    }
    media = await _fetcher(tmp_path, lambda r: httpx.Response(200, json=answer)).resolve_invintus(
        Invintus(event_id="1", client_id="9375922947")
    )

    assert media.audio_url == "https://m-download.invintus.com/9375922947/named_audio.mp3"
    assert media.video_url == "https://m-download.invintus.com/9375922947/h4sh.mp4"


async def test_an_audio_download_with_no_thumbnail_names_no_video(tmp_path):
    named = "https://m-download.invintus.com/9375922947/a.mp3"
    answer = {"data": {"eventStatus": "published", "audioDownload": named}}
    media = await _fetcher(tmp_path, lambda r: httpx.Response(200, json=answer)).resolve_invintus(
        Invintus(event_id="1", client_id="9375922947")
    )

    assert (media.audio_url, media.video_url) == (named, None)


@pytest.mark.parametrize(
    "named",
    [
        "https://cdn.example/9375922947/a.mp3",
        "http://m-download.invintus.com/9375922947/a.mp3",
        "ftp://m-download.invintus.com/a.mp3",
        "/9375922947/a.mp3",
    ],
)
async def test_an_audio_download_off_invintus_https_is_ignored_for_the_hash(tmp_path, named):
    """CR 16: only an Invintus https host keeps the 1 req/s floor and the first-429 hold."""
    answer = {
        "eventStatus": "published",
        "audioDownload": named,
        "videoThumbnail": "https://cdn.invintus.com/1/h4sh.jpg",
    }
    media = await _fetcher(tmp_path, lambda r: httpx.Response(200, json=answer)).resolve_invintus(
        Invintus(event_id="1", client_id="9375922947")
    )

    assert media.audio_url == "https://m-download.invintus.com/9375922947/h4sh_audio.mp3"


async def test_an_audio_download_off_invintus_with_no_hash_is_extractor_failed(tmp_path):
    answer = {"eventStatus": "published", "audioDownload": "https://cdn.example/a.mp3"}
    fetcher = _fetcher(tmp_path, lambda r: httpx.Response(200, json=answer))

    with pytest.raises(PermanentMediaError) as caught:
        await fetcher.resolve_invintus(Invintus(event_id="1", client_id="9375922947"))

    assert caught.value.reason == MediaReason.EXTRACTOR_FAILED


async def test_the_embedder_key_never_follows_a_redirect_off_its_host(tmp_path):
    seen = []

    def handler(request):
        seen.append((request.url.host, request.headers.get("wsc-api-key")))
        if request.url.host == "api.v3.invintus.com":
            return httpx.Response(307, headers={"location": "https://elsewhere.example/detail"})
        return httpx.Response(
            200, json={"eventStatus": "published", "videoThumbnail": "https://c.example/1/h.jpg"}
        )

    await _fetcher(tmp_path, handler).resolve_invintus(Invintus(event_id="1", client_id="1"))

    assert seen == [
        ("api.v3.invintus.com", INVINTUS_EMBEDDER_KEY),
        ("elsewhere.example", None),
    ]


@pytest.mark.parametrize("status", [307, 308])
async def test_a_same_host_redirect_keeps_the_key_the_method_and_the_body(tmp_path, status):
    """CR 20: as Gate B's ``requests`` does; a 307/308 repeats the request where it points."""
    seen = []

    def handler(request):
        seen.append(
            (request.method, request.url.path, request.headers.get("wsc-api-key"), request.content)
        )
        if request.url.path == "/v2/Event/getDetailed":
            return httpx.Response(status, headers={"location": "/v2/Event/getDetailed/"})
        return httpx.Response(
            200, json={"eventStatus": "published", "videoThumbnail": "https://c.example/1/h.jpg"}
        )

    await _fetcher(tmp_path, handler).resolve_invintus(Invintus(event_id="1", client_id="1"))

    first, second = seen
    assert second == ("POST", "/v2/Event/getDetailed/", INVINTUS_EMBEDDER_KEY, first[3])
    assert json.loads(first[3]) == {"clientID": "1", "eventID": "1", "showStreams": True}


async def test_a_see_other_redirect_is_a_get_with_no_body(tmp_path):
    seen = []

    def handler(request):
        seen.append((request.method, request.content))
        if request.url.path == "/v2/Event/getDetailed":
            return httpx.Response(303, headers={"location": "/answer"})
        return httpx.Response(
            200, json={"eventStatus": "published", "videoThumbnail": "https://c.example/1/h.jpg"}
        )

    await _fetcher(tmp_path, handler).resolve_invintus(Invintus(event_id="1", client_id="1"))

    assert seen[1] == ("GET", b"")


async def test_a_lookup_that_is_not_json_is_extractor_failed(tmp_path):
    with pytest.raises(PermanentMediaError) as caught:
        await _fetcher(tmp_path, lambda r: httpx.Response(200, content=b"<html>")).resolve_invintus(
            Invintus(event_id="1", client_id="9375922947")
        )

    assert caught.value.reason == MediaReason.EXTRACTOR_FAILED


async def test_a_held_api_host_refuses_the_lookup_without_a_request(tmp_path):
    HoldBook(tmp_path / "holds").hold("api.v3.invintus.com", status=403, detail="earlier")

    def handler(request):
        raise AssertionError("a held host must get no request")

    with pytest.raises(PermanentMediaError) as caught:
        await _fetcher(tmp_path, handler).resolve_invintus(Invintus(event_id="1", client_id="2"))

    assert caught.value.reason == MediaReason.ORIGIN_REFUSED


# The Search/general fallback (#395): getDetailed names neither download nor hash.
#
# Both fixtures are the live answers for TVW event 2023051127 (WSLCB, 2023-05-24),
# captured 2026-12-22 with the worker's own request; only ``description``,
# ``highlights`` and ``technicians`` (a staff member's name) are trimmed.
# ``totalPages`` is 0 beside ``count: 11`` on the real answer.

FIXTURES = Path(__file__).parent / "fixtures" / "invintus"
EVENT = Invintus(event_id="2023051127", client_id="9375922947")
MEDIA_HASH = "955c6d5a029e5c042590fa5d35e61d9a3c206faf"
SEARCH_PATH = "/v2/Search/general"
DETAIL_PATH = "/v2/Event/getDetailed"


def _fixture(name):
    return json.loads((FIXTURES / name).read_text(encoding="utf-8"))


def _detailed():
    return _fixture("getDetailed-2023051127.json")


def _search():
    return _fixture("search-general-2023-05-24.json")


def _row(answer, event_id="2023051127"):
    return next(row for row in answer["data"] if row["eventID"] == event_id)


def _lookups(search_answers, *, detailed=None, seen=None):
    """getDetailed answers ``detailed``; Search/general answers each of ``search_answers``."""
    pages = iter(search_answers)
    calls = seen if seen is not None else []

    def handler(request):
        calls.append(request)
        if request.url.host != "api.v3.invintus.com":
            raise AssertionError(f"only the API host is asked: {request.url}")
        if request.url.path == DETAIL_PATH:
            return httpx.Response(200, json=detailed if detailed is not None else _detailed())
        if request.url.path == SEARCH_PATH:
            answer = next(pages)
            return (
                answer if isinstance(answer, httpx.Response) else httpx.Response(200, json=answer)
            )
        raise AssertionError(f"unexpected request: {request.url}")

    return handler


def _search_bodies(seen):
    return [json.loads(r.content) for r in seen if r.url.path == SEARCH_PATH]


def test_the_fixtures_carry_no_embedder_key():
    for path in FIXTURES.iterdir():
        assert INVINTUS_EMBEDDER_KEY not in path.read_text(encoding="utf-8")


async def test_a_lookup_with_no_hash_finds_it_on_the_events_day(tmp_path):
    seen = []
    media = await _fetcher(tmp_path, _lookups([_search()], seen=seen)).resolve_invintus(EVENT)

    assert media.video_url == f"https://m-download.invintus.com/9375922947/{MEDIA_HASH}.mp4"
    assert media.audio_url == f"https://m-download.invintus.com/9375922947/{MEDIA_HASH}_audio.mp3"
    assert [r.url.path for r in seen] == [DETAIL_PATH, SEARCH_PATH]
    search = seen[1]
    assert search.method == "POST"
    assert str(search.url) == INVINTUS_SEARCH_URL
    assert search.headers["authorization"] == "embedder"
    assert search.headers["wsc-api-key"] == INVINTUS_EMBEDDER_KEY
    assert search.headers["user-agent"] == "co-replicator/1.0"
    # The event's own day, Pacific as getDetailed gives it, for both bounds.
    assert json.loads(search.content) == {
        "clientID": "9375922947",
        "terms": "*",
        "startDateTime": "2023-05-24 00:00:00",
        "stopDateTime": "2023-05-24 23:59:59",
        "resultMax": 100,
        "resultPage": 1,
    }


async def test_the_fallback_never_names_the_rows_own_hosts(tmp_path):
    """S3 is the dead bucket (cli#1576); Fastly would skip the Invintus floor and hold."""
    media = await _fetcher(tmp_path, _lookups([_search()])).resolve_invintus(EVENT)

    for url in (media.video_url, media.audio_url):
        assert urlsplit(url).hostname == "m-download.invintus.com"
    row = _row(_search())
    assert urlsplit(row["videoDownload"]).hostname == "invintus-client-media.s3.amazonaws.com"
    assert urlsplit(row["audioDownload"]).hostname == "invintus-audio.global.ssl.fastly.net"


async def test_a_row_with_only_an_audio_download_names_the_hash_without_its_suffix(tmp_path):
    answer = _search()
    _row(answer)["videoDownload"] = None

    media = await _fetcher(tmp_path, _lookups([answer])).resolve_invintus(EVENT)

    assert media.video_url == f"https://m-download.invintus.com/9375922947/{MEDIA_HASH}.mp4"
    assert media.audio_url == f"https://m-download.invintus.com/9375922947/{MEDIA_HASH}_audio.mp3"


async def test_the_video_leaf_is_preferred_to_the_audio_leaf(tmp_path):
    answer = _search()
    _row(answer)["audioDownload"] = "https://x.example/9375922947/other_audio.mp3"

    media = await _fetcher(tmp_path, _lookups([answer])).resolve_invintus(EVENT)

    assert media.video_url.endswith(f"/{MEDIA_HASH}.mp4")


@pytest.mark.parametrize(
    ("video", "audio"),
    [
        (None, None),
        ("", ""),
        ("https://x.example/9375922947/h.mov", None),
        (None, "https://x.example/9375922947/h.mp3"),
        ("https://x.example/9375922947/../h.mp4", None),
        ("https://x.example/9375922947/a b.mp4", None),
        (12, ["h_audio.mp3"]),
    ],
)
async def test_a_matched_row_naming_no_usable_leaf_is_extractor_failed(tmp_path, video, audio):
    answer = _search()
    _row(answer).update(videoDownload=video, audioDownload=audio)

    with pytest.raises(PermanentMediaError) as caught:
        await _fetcher(tmp_path, _lookups([answer])).resolve_invintus(EVENT)

    assert caught.value.reason == MediaReason.EXTRACTOR_FAILED
    assert "Search/general" in str(caught.value)


async def test_no_matching_row_is_extractor_failed_naming_both_lookups(tmp_path):
    answer = _search()
    answer["data"] = [row for row in answer["data"] if row["eventID"] != "2023051127"]
    answer["meta"]["count"] = len(answer["data"])

    with pytest.raises(PermanentMediaError) as caught:
        await _fetcher(tmp_path, _lookups([answer])).resolve_invintus(EVENT)

    assert caught.value.reason == MediaReason.EXTRACTOR_FAILED
    message = str(caught.value)
    assert "getDetailed" in message and "Search/general" in message
    assert "2023-05-24" in message


async def test_a_row_of_another_client_is_not_a_match(tmp_path):
    answer = _search()
    _row(answer)["clientID"] = "1"

    with pytest.raises(PermanentMediaError) as caught:
        await _fetcher(tmp_path, _lookups([answer])).resolve_invintus(EVENT)

    assert caught.value.reason == MediaReason.EXTRACTOR_FAILED


async def test_the_caption_hash_is_never_taken_for_the_media(tmp_path):
    """getDetailed's ``captionPath`` is on m-download too, under another hash."""
    assert "m-download.invintus.com" in _detailed()["data"]["captionPath"]
    empty = {"errors": [], "data": [], "meta": {"count": 0, "totalPages": 0, "currentPage": 1}}

    with pytest.raises(PermanentMediaError) as caught:
        await _fetcher(tmp_path, _lookups([empty])).resolve_invintus(EVENT)

    assert caught.value.reason == MediaReason.EXTRACTOR_FAILED


def _paged(rows, *, count, page):
    return {
        "errors": [],
        "data": rows,
        "meta": {"count": count, "totalPages": 0, "currentPage": page},
    }


async def test_a_match_on_the_second_page_is_found(tmp_path):
    whole = _search()
    target = _row(whole)
    others = [row for row in whole["data"] if row is not target]
    seen = []
    handler = _lookups(
        [_paged(others, count=101, page=1), _paged([target], count=101, page=2)], seen=seen
    )

    media = await _fetcher(tmp_path, handler).resolve_invintus(EVENT)

    assert media.video_url.endswith(f"/{MEDIA_HASH}.mp4")
    assert [body["resultPage"] for body in _search_bodies(seen)] == [1, 2]


async def test_paging_stops_at_the_count_not_at_an_empty_page(tmp_path):
    """Observo: a ``resultPage`` past the last clamps to page 1, never an empty list."""
    answer = _search()
    _row(answer)["eventID"] = "elsewhere"
    seen = []

    with pytest.raises(PermanentMediaError):
        await _fetcher(tmp_path, _lookups([answer], seen=seen)).resolve_invintus(EVENT)

    assert [body["resultPage"] for body in _search_bodies(seen)] == [1]


async def test_paging_is_bounded(tmp_path):
    seen = []
    pages = [_paged([], count=1_000_000, page=n) for n in range(1, 100)]

    with pytest.raises(PermanentMediaError) as caught:
        await _fetcher(tmp_path, _lookups(pages, seen=seen)).resolve_invintus(EVENT)

    assert caught.value.reason == MediaReason.EXTRACTOR_FAILED
    assert len(_search_bodies(seen)) == media_fetch.INVINTUS_SEARCH_MAX_PAGES


@pytest.mark.parametrize(
    "answer",
    [
        {"errors": [], "data": None, "meta": "0 records found based on criteria."},
        {"data": "nope"},
        [],
        {"data": [None, 3, "x"], "meta": {"count": 3}},
    ],
)
async def test_a_search_answer_of_another_shape_is_extractor_failed(tmp_path, answer):
    with pytest.raises(PermanentMediaError) as caught:
        await _fetcher(tmp_path, _lookups([answer])).resolve_invintus(EVENT)

    assert caught.value.reason == MediaReason.EXTRACTOR_FAILED


async def test_a_search_answer_that_is_not_json_is_extractor_failed(tmp_path):
    handler = _lookups([httpx.Response(200, content=b"<html>")])

    with pytest.raises(PermanentMediaError) as caught:
        await _fetcher(tmp_path, handler).resolve_invintus(EVENT)

    assert caught.value.reason == MediaReason.EXTRACTOR_FAILED


async def test_an_api_403_on_the_search_holds_the_api_host(tmp_path):
    with pytest.raises(PermanentMediaError) as caught:
        await _fetcher(tmp_path, _lookups([httpx.Response(403)])).resolve_invintus(EVENT)

    assert caught.value.reason == MediaReason.ORIGIN_REFUSED
    assert caught.value.status_code == 403
    assert HoldBook(tmp_path / "holds").held("api.v3.invintus.com").status == 403


async def test_a_429_on_the_search_holds_the_api_host_without_a_retry(tmp_path):
    seen = []

    with pytest.raises(PermanentMediaError) as caught:
        await _fetcher(tmp_path, _lookups([httpx.Response(429)], seen=seen)).resolve_invintus(EVENT)

    assert caught.value.reason == MediaReason.ORIGIN_REFUSED
    assert len(_search_bodies(seen)) == 1


async def test_a_5xx_on_the_search_is_retried(tmp_path):
    handler = _lookups([httpx.Response(502), _search()])

    media = await _fetcher(tmp_path, handler).resolve_invintus(EVENT)

    assert media.video_url.endswith(f"/{MEDIA_HASH}.mp4")


async def test_a_search_out_of_retries_names_its_event(tmp_path):
    """CR 4: many commands can share one day; the transient error says whose search it was."""
    handler = _lookups([httpx.Response(502)] * 3)

    with pytest.raises(TransientMediaError, match="2023051127"):
        await _fetcher(tmp_path, handler).resolve_invintus(EVENT)


async def test_the_search_waits_a_second_after_the_lookup(tmp_path):
    sleeps = []

    await _fetcher(tmp_path, _lookups([_search()]), sleeps=sleeps).resolve_invintus(EVENT)

    assert sleeps and 0.9 < sum(sleeps) <= 1.0


@pytest.mark.parametrize("start", [None, "", "yesterday", 20230524, "2023-13-45 10:00:00"])
async def test_a_lookup_with_no_day_asks_no_search(tmp_path, start):
    detailed = _detailed()
    detailed["data"]["startDateTime"] = start
    seen = []

    with pytest.raises(PermanentMediaError) as caught:
        await _fetcher(tmp_path, _lookups([], detailed=detailed, seen=seen)).resolve_invintus(EVENT)

    assert caught.value.reason == MediaReason.EXTRACTOR_FAILED
    assert [r.url.path for r in seen] == [DETAIL_PATH]


@pytest.mark.parametrize(
    "named",
    [
        {"videoThumbnail": "https://cdn.invintus.com/1/h4sh.jpg"},
        {"audioDownload": "https://m-download.invintus.com/9375922947/a_audio.mp3"},
    ],
)
async def test_a_lookup_naming_a_hash_or_an_audio_download_asks_no_search(tmp_path, named):
    detailed = _detailed()
    detailed["data"].update(named)
    seen = []

    await _fetcher(tmp_path, _lookups([], detailed=detailed, seen=seen)).resolve_invintus(EVENT)

    assert [r.url.path for r in seen] == [DETAIL_PATH]


async def test_an_audio_download_off_invintus_still_asks_the_search(tmp_path):
    """CR 2: an ignored Fastly ``audioDownload`` (CR 16) names nothing, so the search runs."""
    detailed = _detailed()
    detailed["data"]["audioDownload"] = _row(_search())["audioDownload"]
    seen = []

    media = await _fetcher(
        tmp_path, _lookups([_search()], detailed=detailed, seen=seen)
    ).resolve_invintus(EVENT)

    assert [r.url.path for r in seen] == [DETAIL_PATH, SEARCH_PATH]
    assert media.video_url == f"https://m-download.invintus.com/9375922947/{MEDIA_HASH}.mp4"
    assert media.audio_url == f"https://m-download.invintus.com/9375922947/{MEDIA_HASH}_audio.mp3"


# Resuming a download (#371, Findings 3 and 4).

BODY = bytes(range(256)) * 40  # 10,240 bytes, every prefix distinct
CUT = 4096
ETAG = '"v1"'


@pytest.fixture
def small_chunks(monkeypatch):
    """httpx buffers ``aiter_bytes`` up to the chunk size: 1 MiB would hide a 4 KiB cut."""
    monkeypatch.setattr("src.worker.media_fetch._CHUNK", 1024)


def _cut_after(data, at):
    async def chunks():
        yield data[:at]
        raise httpx.ReadError("the origin dropped the connection")

    return chunks()


def _partial(path, *, data=BODY[:CUT], url="https://example.org/a.mp4", validator=None, total=None):
    """A partial a stopped delivery left: its bytes and what they were fetched as."""
    part_of(path).write_bytes(data)
    part_record_of(path).write_text(
        json.dumps(
            {
                "url": url,
                "validator": validator or {"etag": ETAG},
                "total": len(BODY) if total is None else total,
            }
        )
    )


def _range_answer(request, *, etag=ETAG, total=len(BODY)):
    start = int(request.headers["range"].removeprefix("bytes=").rstrip("-"))
    return httpx.Response(
        206,
        content=BODY[start:],
        headers={"etag": etag, "content-range": f"bytes {start}-{total - 1}/{total}"},
    )


async def test_a_dropped_body_resumes_with_a_range_in_the_same_delivery(tmp_path, small_chunks):
    """The in-handler retry resumes too: a 206 with the same validator appends."""
    seen = []

    def handler(request):
        seen.append(dict(request.headers))
        if len(seen) == 1:
            return httpx.Response(200, content=_cut_after(BODY, CUT), headers={"etag": ETAG})
        return _range_answer(request)

    got = await _fetcher(tmp_path, handler).download("https://example.org/a.mp4", tmp_path / "a")

    assert "range" not in seen[0]
    assert seen[1]["range"] == f"bytes={CUT}-"
    assert seen[1]["if-range"] == ETAG
    assert (tmp_path / "a").read_bytes() == BODY
    assert got.sha256 == hashlib.sha256(BODY).hexdigest()
    assert got.size_bytes == len(BODY)
    assert not part_of(tmp_path / "a").exists()
    assert not part_record_of(tmp_path / "a").exists()


async def test_breaks_that_each_make_progress_never_spend_the_retries(tmp_path, small_chunks):
    """2026-12-21: Invintus cut a TVW MP4 every ~2.5 min, each attempt resuming further on.

    An attempt that grew the partial isn't a failing request: the budget counts only
    attempts that made no progress, so a long file outlasts any number of such cuts.
    """
    cuts = [1024 * k for k in range(1, 7)]  # six breaks, each further than the last
    seen = []

    def handler(request):
        seen.append(dict(request.headers))
        start = int(request.headers.get("range", "bytes=0-").removeprefix("bytes=").rstrip("-"))
        if cuts:
            end = cuts.pop(0)
            body = _cut_after(BODY[start:], end - start)
            if start == 0:
                return httpx.Response(200, content=body, headers={"etag": ETAG})
            return httpx.Response(
                206,
                content=body,
                headers={
                    "etag": ETAG,
                    "content-range": f"bytes {start}-{len(BODY) - 1}/{len(BODY)}",
                },
            )
        return _range_answer(request)

    got = await _fetcher(tmp_path, handler).download("https://example.org/a.mp4", tmp_path / "a")

    assert len(seen) == 7
    assert got.sha256 == hashlib.sha256(BODY).hexdigest()


async def test_breaks_that_make_no_progress_still_spend_the_retries(tmp_path, small_chunks):
    seen = []

    def handler(request):
        seen.append(1)
        if len(seen) == 1:
            return httpx.Response(200, content=_cut_after(BODY, CUT), headers={"etag": ETAG})
        start = int(request.headers["range"].removeprefix("bytes=").rstrip("-"))
        return httpx.Response(
            206,
            content=_cut_after(BODY[start:], 0),
            headers={"etag": ETAG, "content-range": f"bytes {start}-{len(BODY) - 1}/{len(BODY)}"},
        )

    with pytest.raises(TransientMediaError):
        await _fetcher(tmp_path, handler).download("https://example.org/a.mp4", tmp_path / "a")

    assert len(seen) == 4, "the first attempt progressed, so three more without progress"


async def test_a_partial_a_stop_left_resumes_on_the_next_delivery(tmp_path):
    dest = tmp_path / "a"
    _partial(dest)
    seen = []

    def handler(request):
        seen.append(request.headers.get("range"))
        return _range_answer(request)

    got = await _fetcher(tmp_path, handler).download("https://example.org/a.mp4", dest)

    assert seen == [f"bytes={CUT}-"]
    assert dest.read_bytes() == BODY
    # The digest is of the whole file, never of the part this delivery received.
    assert got.sha256 == hashlib.sha256(BODY).hexdigest()


async def test_a_200_to_a_range_request_restarts_the_file(tmp_path):
    """The origin ignored the range: its whole body replaces the partial, never appends."""
    dest = tmp_path / "a"
    _partial(dest, data=b"\xff" * CUT)

    got = await _fetcher(
        tmp_path, lambda r: httpx.Response(200, content=BODY, headers={"etag": ETAG})
    ).download("https://example.org/a.mp4", dest)

    assert dest.read_bytes() == BODY
    assert got.sha256 == hashlib.sha256(BODY).hexdigest()


async def test_a_206_with_another_validator_restarts_the_file(tmp_path):
    """TVW re-encodes under one eventID (cli#1576): two encodes are never spliced."""
    dest = tmp_path / "a"
    _partial(dest, data=b"\xff" * CUT)
    seen = []

    def handler(request):
        seen.append(request.headers.get("range"))
        if "range" in request.headers:
            return _range_answer(request, etag='"v2"')
        return httpx.Response(200, content=BODY, headers={"etag": '"v2"'})

    await _fetcher(tmp_path, handler).download("https://example.org/a.mp4", dest)

    assert seen == [f"bytes={CUT}-", None]
    assert dest.read_bytes() == BODY


async def test_a_206_at_another_offset_or_total_restarts_the_file(tmp_path):
    dest = tmp_path / "a"
    _partial(dest, data=b"\xff" * CUT)
    seen = []

    def handler(request):
        seen.append(request.headers.get("range"))
        if "range" in request.headers:
            return httpx.Response(
                206,
                content=BODY,
                headers={"etag": ETAG, "content-range": f"bytes 0-{len(BODY) - 1}/{len(BODY)}"},
            )
        return httpx.Response(200, content=BODY, headers={"etag": ETAG})

    await _fetcher(tmp_path, handler).download("https://example.org/a.mp4", dest)

    assert seen == [f"bytes={CUT}-", None]
    assert dest.read_bytes() == BODY


async def test_a_416_restarts_the_file_rather_than_failing_it(tmp_path):
    dest = tmp_path / "a"
    _partial(dest)
    seen = []

    def handler(request):
        seen.append(request.headers.get("range"))
        if "range" in request.headers:
            return httpx.Response(416)
        return httpx.Response(200, content=BODY, headers={"etag": ETAG})

    await _fetcher(tmp_path, handler).download("https://example.org/a.mp4", dest)

    assert seen == [f"bytes={CUT}-", None]
    assert dest.read_bytes() == BODY


@pytest.mark.parametrize(
    "headers",
    [{}, {"etag": 'W/"weak"'}],
    ids=["no-validator", "weak-etag"],
)
async def test_a_body_with_no_strong_validator_is_never_resumed(tmp_path, small_chunks, headers):
    seen = []

    def handler(request):
        seen.append(request.headers.get("range"))
        if len(seen) == 1:
            return httpx.Response(200, content=_cut_after(BODY, CUT), headers=headers)
        return httpx.Response(200, content=BODY, headers=headers)

    await _fetcher(tmp_path, handler).download("https://example.org/a.mp4", tmp_path / "a")

    assert seen == [None, None]
    assert (tmp_path / "a").read_bytes() == BODY


async def test_last_modified_is_the_validator_without_a_strong_etag(tmp_path, small_chunks):
    stamp = "Wed, 16 Dec 2026 10:00:00 GMT"
    seen = []

    def handler(request):
        seen.append(dict(request.headers))
        if len(seen) == 1:
            return httpx.Response(
                200,
                content=_cut_after(BODY, CUT),
                headers={"etag": 'W/"weak"', "last-modified": stamp},
            )
        start = CUT
        return httpx.Response(
            206,
            content=BODY[start:],
            headers={
                "last-modified": stamp,
                "content-range": f"bytes {start}-{len(BODY) - 1}/{len(BODY)}",
            },
        )

    await _fetcher(tmp_path, handler).download("https://example.org/a.mp4", tmp_path / "a")

    assert seen[1]["if-range"] == stamp
    assert (tmp_path / "a").read_bytes() == BODY


async def test_a_partial_of_another_url_is_dropped(tmp_path):
    """Invintus re-resolves each delivery: a new hash names a new URL."""
    dest = tmp_path / "a"
    _partial(dest, url="https://example.org/old.mp4")
    seen = []

    def handler(request):
        seen.append(request.headers.get("range"))
        return httpx.Response(200, content=BODY, headers={"etag": ETAG})

    await _fetcher(tmp_path, handler).download("https://example.org/a.mp4", dest)

    assert seen == [None]
    assert dest.read_bytes() == BODY


async def test_the_range_goes_on_every_redirect_hop(tmp_path):
    dest = tmp_path / "a"
    _partial(dest)

    def handler(request):
        if request.url.host == "example.org":
            return httpx.Response(302, headers={"location": "https://cdn.example.net/a.mp4"})
        return _range_answer(request)

    await _fetcher(tmp_path, handler).download("https://example.org/a.mp4", dest)

    assert dest.read_bytes() == BODY


async def test_the_ceiling_counts_the_kept_prefix(tmp_path):
    dest = tmp_path / "a"
    _partial(dest)

    with pytest.raises(FileFailed) as caught:
        await _fetcher(tmp_path, _range_answer, max_bytes=len(BODY) - 1).download(
            "https://example.org/a.mp4", dest
        )

    assert _failed(caught).reason == MediaReason.MEDIA_TOO_LARGE
    assert not part_of(dest).exists()
    assert not part_record_of(dest).exists()


async def test_room_is_asked_for_the_remainder_only(tmp_path, monkeypatch):
    dest = tmp_path / "a"
    _partial(dest)
    fetcher = _fetcher(tmp_path, _range_answer)
    asked = []
    real_room = fetcher.room

    def room(directory, needed):
        asked.append(needed)
        return real_room(directory, needed)

    monkeypatch.setattr(fetcher, "room", room)

    await fetcher.download("https://example.org/a.mp4", dest)

    assert asked == [len(BODY) - CUT]


async def test_a_cancelled_download_keeps_its_partial(tmp_path, small_chunks):
    """A stop: the next delivery resumes what arrived."""
    arrived = asyncio.Event()

    async def chunks():
        yield BODY[:CUT]
        arrived.set()
        await asyncio.Event().wait()

    def handler(request):
        return httpx.Response(200, content=chunks(), headers={"etag": ETAG})

    dest = tmp_path / "a"
    task = asyncio.ensure_future(
        _fetcher(tmp_path, handler).download("https://example.org/a.mp4", dest)
    )
    await asyncio.wait_for(arrived.wait(), 5)
    await asyncio.sleep(0.05)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task

    assert part_of(dest).read_bytes() == BODY[:CUT]
    record = json.loads(part_record_of(dest).read_text())
    assert record == {
        "url": "https://example.org/a.mp4",
        "validator": {"etag": ETAG},
        "total": None,
    }


async def test_a_failed_file_deletes_its_partial(tmp_path):
    async def chunks():
        yield BODY
        yield BODY

    def handler(request):
        return httpx.Response(200, content=chunks(), headers={"etag": ETAG})

    dest = tmp_path / "a"
    with pytest.raises(FileFailed):
        await _fetcher(tmp_path, handler, max_bytes=len(BODY) + 1).download(
            "https://example.org/a.mp4", dest
        )

    assert not part_of(dest).exists()
    assert not part_record_of(dest).exists()
    assert not dest.exists()


async def test_a_whole_file_is_kept_and_reused_without_a_request(tmp_path):
    """Finding 4: a redelivery re-hashes a finished file instead of fetching it again."""
    calls = []

    def handler(request):
        calls.append(1)
        return httpx.Response(200, content=BODY, headers={"content-type": "video/mp4"})

    dest = tmp_path / "a"
    first = await _fetcher(tmp_path, handler).download("https://example.org/a.mp4", dest)
    again = await _fetcher(tmp_path, handler).download("https://example.org/a.mp4", dest)

    assert calls == [1]
    assert again == first  # its fetched_at is when its last byte arrived


async def test_a_whole_file_of_another_url_is_fetched_again(tmp_path):
    dest = tmp_path / "a"
    await _fetcher(tmp_path, lambda r: httpx.Response(200, content=b"old")).download(
        "https://example.org/old.mp4", dest
    )

    got = await _fetcher(tmp_path, lambda r: httpx.Response(200, content=BODY)).download(
        "https://example.org/a.mp4", dest
    )

    assert got.sha256 == hashlib.sha256(BODY).hexdigest()


async def test_a_whole_file_whose_bytes_changed_is_fetched_again(tmp_path):
    dest = tmp_path / "a"
    await _fetcher(tmp_path, lambda r: httpx.Response(200, content=BODY)).download(
        "https://example.org/a.mp4", dest
    )
    dest.write_bytes(b"\xff" + BODY[1:])
    calls = []

    def handler(request):
        calls.append(1)
        return httpx.Response(200, content=BODY)

    got = await _fetcher(tmp_path, handler).download("https://example.org/a.mp4", dest)

    assert calls == [1]
    assert got.sha256 == hashlib.sha256(BODY).hexdigest()


# More than one command at a time (#370): one fetcher, N media loops.


def _concurrent_fetcher(tmp_path, handler, *, pacer=None, reserve=0):
    """A fetcher that really sleeps, so concurrent waits overlap as they do live."""
    transport = GuardedTransport(
        httpx.MockTransport(handler), blocked=blocked_networks(None), resolve=_public
    )
    return MediaFetcher(
        client=httpx.AsyncClient(transport=transport, follow_redirects=False),
        pacer=pacer or HostPacer(0.0),
        holds=HoldBook(tmp_path / "holds"),
        guard=DestinationGuard(blocked=blocked_networks(None), resolve=_public),
        max_bytes=10**8,
        disk_reserve_bytes=reserve,
        stop=asyncio.Event(),
        retry_delays=(),
    )


def _gaps(stamps):
    stamps = sorted(stamps)
    return [b - a for a, b in zip(stamps, stamps[1:], strict=False)]


# Scheduling jitter between the loop's timer and the stamp the handler takes. The
# failures these tests catch are gaps of ~0.1 ms, so a wide margin still tells them apart.
_SLACK = 0.02


async def test_concurrent_invintus_lookups_keep_the_one_second_floor(tmp_path, monkeypatch):
    """Finding 1: two commands that wait together must not send together."""
    monkeypatch.setattr(pacing, "INVINTUS_INTERVAL_SECONDS", 0.1)
    sent = []

    def handler(request):
        sent.append(time.monotonic())
        return httpx.Response(200, json={"data": {"eventStatus": "published"}})

    fetcher = _concurrent_fetcher(tmp_path, handler)
    lookups = [fetcher.resolve_invintus(Invintus(client_id=1, event_id=str(i))) for i in range(4)]
    await asyncio.gather(*lookups, return_exceptions=True)

    assert len(sent) == 4
    assert min(_gaps(sent)) >= 0.1 - _SLACK


async def test_concurrent_requests_to_one_host_keep_its_pacer_interval(tmp_path):
    """Finding 1's other half: past three waiting rounds, a request went out unchecked."""
    sent = []

    def handler(request):
        sent.append(time.monotonic())
        return httpx.Response(200, content=b"x")

    fetcher = _concurrent_fetcher(tmp_path, handler, pacer=HostPacer(0.1))
    await asyncio.gather(
        *(fetcher.download(f"https://example.org/{i}.mp4", tmp_path / f"f{i}") for i in range(6))
    )

    assert len(sent) == 6
    assert min(_gaps(sent)) >= 0.1 - _SLACK


class _Held:
    """Bodies that stream one chunk, then wait to be released, per request path."""

    def __init__(self, size=100):
        self.size = size
        self.release: dict[str, asyncio.Event] = {}
        self.started: list[str] = []

    def __call__(self, request):
        path = request.url.path
        self.started.append(f"{request.url.host}{path}")
        gate = self.release.setdefault(path, asyncio.Event())

        async def body():
            yield b"x" * (self.size // 2)
            await gate.wait()
            yield b"x" * (self.size - self.size // 2)

        return httpx.Response(200, content=body(), headers={"content-length": str(self.size)})

    def finish(self, path):
        self.release.setdefault(path, asyncio.Event()).set()


async def _until(condition):
    async with asyncio.timeout(2.0):
        while not condition():  # noqa: ASYNC110 — a test's poll of another task's progress
            await asyncio.sleep(0.005)


async def test_one_invintus_download_at_a_time_per_host(tmp_path, monkeypatch):
    """Finding 2: N long connections to m-download are not what archiver#410 agreed."""
    monkeypatch.setattr(pacing, "INVINTUS_INTERVAL_SECONDS", 0.0)
    origin = _Held()
    fetcher = _concurrent_fetcher(tmp_path, origin)
    first = asyncio.ensure_future(
        fetcher.download("https://m-download.invintus.com/1/a.mp4", tmp_path / "a")
    )
    # The first holds the slot before the second asks: started together, either could
    # win it, and an assertion on which one flaked (7 in 40 runs).
    await _until(lambda: len(origin.started) == 1)
    second = asyncio.ensure_future(
        fetcher.download("https://m-download.invintus.com/1/b.mp4", tmp_path / "b")
    )
    await asyncio.sleep(0.05)

    assert origin.started == ["m-download.invintus.com/1/a.mp4"]
    origin.finish("/1/a.mp4")
    await first
    await _until(lambda: len(origin.started) == 2)
    origin.finish("/1/b.mp4")
    await second


async def test_other_hosts_download_concurrently(tmp_path):
    """YouTube and plain HTTP take N: only Invintus is capped."""
    origin = _Held()
    fetcher = _concurrent_fetcher(tmp_path, origin)
    downloads = [
        asyncio.ensure_future(fetcher.download(f"https://example.org/{n}.mp4", tmp_path / n))
        for n in ("a", "b")
    ]

    await _until(lambda: len(origin.started) == 2)
    origin.finish("/a.mp4")
    origin.finish("/b.mp4")
    await asyncio.gather(*downloads)


async def test_a_hold_one_command_sets_refuses_the_other_s_next_request(tmp_path, monkeypatch):
    """Finding 2: the queued download asks nothing of a host the first one held."""
    monkeypatch.setattr(pacing, "INVINTUS_INTERVAL_SECONDS", 0.0)
    asked = []

    async def handler(request):
        asked.append(request.url.path)
        await asyncio.sleep(0.02)  # a real round trip: the other command is waiting by now
        return httpx.Response(429)

    fetcher = _concurrent_fetcher(tmp_path, handler)
    results = await asyncio.gather(
        fetcher.download("https://m-download.invintus.com/1/a.mp4", tmp_path / "a"),
        fetcher.download("https://m-download.invintus.com/1/b.mp4", tmp_path / "b"),
        return_exceptions=True,
    )

    assert len(asked) == 1
    assert all(isinstance(r, FileFailed) for r in results)
    assert {r.reason for r in results} == {MediaReason.ORIGIN_REFUSED}


def _free_disk(monkeypatch, free_of):
    """``shutil.disk_usage`` answering ``free_of()`` free bytes, as statvfs would."""

    class Usage:
        def __init__(self):
            self.free = free_of()

    monkeypatch.setattr(media_fetch.shutil, "disk_usage", lambda path: Usage())


async def test_two_downloads_cannot_both_take_room_only_one_fits(tmp_path, monkeypatch):
    """Finding 3: the second check sees the first's reservation, not the same free space."""
    _free_disk(monkeypatch, lambda: 150)
    origin = _Held(size=100)
    fetcher = _concurrent_fetcher(tmp_path, origin)
    first = asyncio.ensure_future(fetcher.download("https://example.org/a.mp4", tmp_path / "a"))
    await _until(lambda: len(origin.started) == 1)

    # Bounded: without a ledger the second download starts and waits on its body.
    with pytest.raises(TransientMediaError, match="scratch"):
        async with asyncio.timeout(2.0):
            await fetcher.download("https://example.org/b.mp4", tmp_path / "b")

    origin.finish("/a.mp4")
    await first
    # Released with the file: the next one fits again.
    origin.finish("/c.mp4")
    await fetcher.download("https://example.org/c.mp4", tmp_path / "c")


async def test_a_reservation_shrinks_as_its_bytes_land(tmp_path, monkeypatch):
    """Bytes on disk are statvfs's to count; the ledger holds only what is still to come."""
    part = tmp_path / "a.part"
    mib = 1024 * 1024
    _free_disk(monkeypatch, lambda: 4 * mib - (part.stat().st_size if part.exists() else 0))
    # Whole 1 MiB chunks, the size the stream is written in, so what arrived is on disk.
    origin = _Held(size=2 * mib)
    fetcher = _concurrent_fetcher(tmp_path, origin)
    first = asyncio.ensure_future(fetcher.download("https://example.org/a.mp4", tmp_path / "a"))
    await _until(lambda: part.exists() and part.stat().st_size == mib)

    # 4 MiB - 1 on disk - 1 still owed = 2 MiB: room for exactly this one.
    with fetcher.room(tmp_path, 2 * mib):
        pass

    origin.finish("/a.mp4")
    await first


def test_room_is_held_until_released(tmp_path, monkeypatch):
    """An encode's estimate is held for the encode, then given back (Finding 3)."""
    _free_disk(monkeypatch, lambda: 100)
    fetcher = _concurrent_fetcher(tmp_path, lambda r: httpx.Response(200))

    with fetcher.room(tmp_path, 60):
        with pytest.raises(TransientMediaError, match="scratch"), fetcher.room(tmp_path, 60):
            pass
    with fetcher.room(tmp_path, 60):
        pass


async def test_a_hold_set_while_a_request_waits_its_pace_refuses_it(tmp_path, monkeypatch):
    """CR 1: lookups aren't capped, so the second waits its 1 s slot while the first is held."""
    monkeypatch.setattr(pacing, "INVINTUS_INTERVAL_SECONDS", 0.1)
    asked = []

    async def handler(request):
        asked.append(request.url.path)
        # Answered inside the second lookup's pace wait, as a real round trip would be.
        await asyncio.sleep(0.02)
        return httpx.Response(403)

    fetcher = _concurrent_fetcher(tmp_path, handler)
    results = await asyncio.gather(
        *(fetcher.resolve_invintus(Invintus(client_id=1, event_id=str(i))) for i in range(2)),
        return_exceptions=True,
    )

    assert len(asked) == 1
    assert all(isinstance(r, PermanentMediaError) for r in results), results
    assert {r.reason for r in results} == {MediaReason.ORIGIN_REFUSED}


async def test_a_kept_whole_file_is_reused_without_waiting_for_the_slot(tmp_path, monkeypatch):
    """CR 7: re-hashing what a stop kept opens no connection, so it takes no Invintus slot."""
    monkeypatch.setattr(pacing, "INVINTUS_INTERVAL_SECONDS", 0.0)
    kept_url = "https://m-download.invintus.com/1/kept.mp3"
    whole = _concurrent_fetcher(tmp_path, lambda r: httpx.Response(200, content=BODY))
    first = await whole.download(kept_url, tmp_path / "kept")
    origin = _Held()
    fetcher = _concurrent_fetcher(tmp_path, origin)
    busy = asyncio.ensure_future(
        fetcher.download("https://m-download.invintus.com/1/busy.mp4", tmp_path / "busy")
    )
    await _until(lambda: len(origin.started) == 1)

    async with asyncio.timeout(1.0):
        again = await fetcher.download(kept_url, tmp_path / "kept")

    assert again == first
    origin.finish("/1/busy.mp4")
    await busy
