"""The media fetch layer (#362): guarded downloads to disk, Invintus, holds and pacing.

Every origin is an ``httpx.MockTransport`` behind the real ``GuardedTransport``, so the
destination guard runs exactly as in production; the resolver is faked.
"""

import asyncio
import hashlib
import json

import httpx
import pytest

from src.core.errors import MediaReason, PermanentMediaError, TransientMediaError
from src.worker.egress import DestinationGuard, GuardedTransport, blocked_networks
from src.worker.media_fetch import (
    INVINTUS_API_URL,
    INVINTUS_EMBEDDER_KEY,
    USER_AGENT,
    FileFailed,
    HoldBook,
    MediaFetcher,
    hash_of_thumbnail,
)
from src.worker.media_plan import Invintus
from src.worker.pacing import HostPacer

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

    async def sleep(seconds):
        recorded.append(seconds)

    return MediaFetcher(
        client=client,
        pacer=pacer or HostPacer(0.0),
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


# The hold book.


def test_a_hold_outlives_the_book_that_wrote_it(tmp_path):
    HoldBook(tmp_path).hold("api.v3.invintus.com", status=429, detail="first refusal")

    held = HoldBook(tmp_path).held("api.v3.invintus.com")

    assert held is not None
    assert held.status == 429
    assert "first refusal" in held.detail


def test_an_operator_clears_a_hold_by_removing_its_file(tmp_path):
    book = HoldBook(tmp_path)
    book.hold("m-download.invintus.com", status=503, detail="x")

    (tmp_path / "m-download.invintus.com").unlink()

    assert book.held("m-download.invintus.com") is None


def test_a_host_never_held_is_not_held(tmp_path):
    assert HoldBook(tmp_path / "missing").held("example.org") is None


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
    assert HoldBook(tmp_path / "holds").held("m-download.invintus.com").status == status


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
    assert HoldBook(tmp_path / "holds").held("api.v3.invintus.com").status == 403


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
