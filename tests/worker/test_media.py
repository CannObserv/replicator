"""The ``content.media`` handler end to end, with fake tools and a fake origin (#362).

The origin is an ``httpx.MockTransport`` behind the real destination guard; ffmpeg,
ffprobe and yt-dlp are one fake ``run`` and ``probe``; the writers and the permanent
store are fakes. What is real: the refusal order, what is fetched for which outputs,
the per-output fates, the keys, the deadline and the stop.
"""

import asyncio
import hashlib
import json
import stat
from datetime import UTC, datetime
from pathlib import Path
from types import MappingProxyType

import httpx
import pytest
from co_core.effects.gcs import GcsCreateOutcome, GcsCreateResult
from co_core.pure.models.changes import ContentMediaCommand, MediaDestination

from src.core.errors import MediaReason, PermanentMediaError, TransientMediaError
from src.worker.aliases import AliasBinding, AliasTable
from src.worker.egress import DestinationGuard, GuardedTransport, blocked_networks
from src.worker.holds import HoldBook
from src.worker.media import (
    CANCEL_GRACE_SECONDS,
    STARTED_MARKER,
    Analysis,
    Kept,
    MediaOutcome,
    Tools,
    build_media_handler,
)
from src.worker.media_fetch import FileFailed, MediaFetcher
from src.worker.media_store import SeedIndex, Written
from src.worker.media_tools import Probe, ToolError
from src.worker.pacing import HostPacer
from src.worker.replicate import GCS_OPTIONS
from tests.worker.conftest import Clock

ANALYSIS = "analysis-audio/1"
MP3 = b"ID3-mp3-bytes"
MP4 = b"mp4-video-bytes" * 10
HASH_URL = "https://cdn.invintus.com/9375922947/h4sh.jpg"
TVW = "https://tvw.org/watch/?eventID=2024011234"
YT = "https://www.youtube.com/watch?v=dQw4w9WgXcQ"


def sha(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


async def _public(host, port):
    return ["93.184.216.34"]


class Origin:
    """Invintus and a plain host. ``bodies`` maps a URL path to bytes or a status."""

    def __init__(self, bodies=None, content_types=None):
        self.bodies = {
            "/9375922947/h4sh_audio.mp3": MP3,
            "/9375922947/h4sh.mp4": MP4,
            **(bodies or {}),
        }
        self.content_types = content_types or {}
        self.requests = []
        self.detail_status = 200
        self.detail = {"eventStatus": "published", "videoThumbnail": HASH_URL}

    def __call__(self, request):
        self.requests.append(f"{request.method} {request.url.host}{request.url.path}")
        if request.url.host == "api.v3.invintus.com":
            return httpx.Response(self.detail_status, json={"data": self.detail})
        body = self.bodies.get(request.url.path, 404)
        if isinstance(body, int):
            return httpx.Response(body)
        return httpx.Response(
            200,
            content=body,
            headers={
                "content-type": self.content_types.get(request.url.path, "application/octet-stream")
            },
        )


PROBES = {
    "rendition.mp3": Probe(("mp3",), False, True, "mp3", None, 25_057, 7_213_440_000),
    "video.mp4": Probe(("mov", "mp4"), True, True, "aac", "h264", 0, 7_213_504_000),
    "audio": Probe(("matroska", "webm"), False, True, "opus", None, -7_000, 3_600_021_000),
    "video": Probe(("matroska", "webm"), True, False, None, "vp9", 0, 3_600_000_000),
    "audio_track": Probe(("mov", "mp4"), False, True, "aac", None, 0, 1),
}


class FakeTools:
    """ffprobe by file name; ffmpeg writes ``derived:<output name>``; yt-dlp from ``info``."""

    def __init__(
        self, probes=None, info=None, yt_bodies=None, fail=None, hang=False, yt_error=None
    ):
        self.probes = {**PROBES, **(probes or {})}
        self.info = info
        self.yt_error = yt_error
        self.yt_bodies = yt_bodies or {}
        self.fail = fail or set()
        self.hang = hang
        self.argvs = []

    async def probe(self, path: Path) -> Probe:
        return self.probes[path.name]

    async def run(self, argv, **kwargs):
        self.argvs.append(argv)
        if self.hang:
            await self.hung()
        if any("yt_dlp" in a for a in argv):
            if self.yt_error is not None:
                raise ToolError(self.yt_error)
            if "-J" in argv:
                return json.dumps(self.info).encode()
            out = Path(argv[argv.index("-o") + 1])
            await asyncio.to_thread(out.write_bytes, self.yt_bodies[argv[argv.index("-f") + 1]])
            return b""
        out = Path(argv[-1])
        if out.name in self.fail:
            raise ToolError(f"ffmpeg exited 1: cannot make {out.name}")
        out.write_bytes(f"derived:{out.name}".encode())
        return b""

    async def hung(self):
        """A tool that never finishes; a subclass says how it takes its cancel."""
        await asyncio.sleep(3600)

    async def versions(self):
        return {"ffmpeg": "6.1.1-3ubuntu5", "libopus": "libopus 1.4", "yt-dlp": "2026.12.12"}


class FakeWriter:
    def __init__(self, bucket="co-gcs-media", *, fail=None):
        self.bucket = bucket
        self.writes = {}
        self.copies = {}
        self.fail = fail

    async def write_if_absent(
        self, name, path, *, content_type, digests, session_file=None, options=None
    ):
        if self.fail is not None:
            raise self.fail
        self.writes[name] = (path.read_bytes(), content_type)
        self.options = {**getattr(self, "options", {}), name: options}
        self.session_files = {**getattr(self, "session_files", {}), name: session_file}
        return Written(
            uri=f"gs://{self.bucket}/{name}",
            public_url=f"https://storage.googleapis.com/{self.bucket}/{name}",
            created=True,
        )

    async def copy_if_absent(
        self, name, *, source_bucket, source_name, content_type, digests, options=None
    ):
        if self.fail is not None:
            raise self.fail
        self.copies[name] = (source_bucket, source_name, content_type, options)
        return Written(
            uri=f"gs://{self.bucket}/{name}",
            public_url=f"https://storage.googleapis.com/{self.bucket}/{name}",
            created=True,
        )


class FakeStore:
    def __init__(self):
        self.stored = {}

    def uri_for(self, digest):
        return f"gs://co-gcs-example-permanent/blobs/{digest}.bin"

    def store_file(self, path, digest, media_type):
        self.stored[digest] = (Path(path).read_bytes(), media_type)
        return self.uri_for(digest)


class FakeCopier:
    def __init__(self):
        self.effects = []

    async def copy_if_absent(self, effect):
        self.effects.append(effect)
        return GcsCreateResult(
            outcome=GcsCreateOutcome.WROTE, blob_name=effect.blob_name, public_url="u"
        )


def _command(
    url=TVW,
    outputs=None,
    stems=None,
    *,
    provider="gcs",
    alias="gcs-media",
    object_options=None,
    keep=False,
    storage_class=None,
):
    outputs = (
        outputs if outputs is not None else ["full", "audio_track", "audio_rendition", ANALYSIS]
    )
    kept = [o for o in outputs if o != ANALYSIS]
    stems = stems if stems is not None else {o: f"orgs/x/events/{o}" for o in kept}
    return ContentMediaCommand(
        occurred_at=datetime(2026, 12, 18, tzinfo=UTC),
        command_id="01JMEDIA",
        url=url,
        info_source_id="src-1",
        outputs=outputs,
        destination=(
            MediaDestination(
                provider=provider,
                credentials_alias=alias,
                stems=stems,
                object_options=object_options,
                info_item_rep_spec_id="rs",
            )
            if kept
            else None
        ),
        keep_originals=keep,
        kept_storage_class=storage_class,
    )


class Deadline:
    """The handler's own deadline, expired by the test once the work it waits for is done.

    A short real one can pass before that work: a GC pause outlasts it (#434).
    """

    SECONDS = 1234.5  # far past any test, and how the handler's timeout is told from others

    def __init__(self, monkeypatch):
        self.scopes = []
        real = asyncio.timeout

        def timeout(delay):
            scope = real(delay)
            if delay == self.SECONDS:
                self.scopes.append(scope)
            return scope

        monkeypatch.setattr(asyncio, "timeout", timeout)

    def expire(self):
        assert len(self.scopes) == 1, f"the handler set its deadline {len(self.scopes)} times"
        self.scopes[0].reschedule(asyncio.get_running_loop().time())


class Harness:
    def __init__(
        self,
        tmp_path,
        *,
        origin=None,
        tools=None,
        max_bytes=10**6,
        seed=None,
        deadline=60.0,
        writers=None,
        kept=None,
        kept_wired=True,
    ):
        self.origin = origin or Origin()
        self.tools = tools or FakeTools()
        self.writer = FakeWriter()
        # The permanent bucket's own writer (#388): FakeStore's bucket, so its uri is uri_for's.
        self.kept_writer = kept if kept is not None else FakeWriter("co-gcs-example-permanent")
        self.store = FakeStore()
        self.copier = FakeCopier()
        self.stop = asyncio.Event()
        self.published: list[tuple[ContentMediaCommand, MediaOutcome]] = []
        self.scratch = tmp_path / "scratch"
        self.holds = tmp_path / "holds"
        guard = DestinationGuard(blocked=blocked_networks(None), resolve=_public)
        client = httpx.AsyncClient(
            transport=GuardedTransport(
                httpx.MockTransport(self.origin), blocked=blocked_networks(None), resolve=_public
            )
        )

        clock = Clock()

        async def no_sleep(seconds):
            clock.advance(seconds)  # slept on the pacer's clock, not the wall's

        fetcher = MediaFetcher(
            client=client,
            pacer=HostPacer(0.0, clock=clock),
            holds=HoldBook(self.holds),
            guard=guard,
            max_bytes=max_bytes,
            disk_reserve_bytes=0,
            stop=self.stop,
            sleep=no_sleep,
            retry_delays=(0.0,),
        )

        async def source_md5(bucket, key):
            return "bWQ1"

        async def complete(command, outcome):
            self.published.append((command, outcome))

        self.handle = build_media_handler(
            fetcher=fetcher,
            aliases=AliasTable(
                MappingProxyType(
                    {
                        "gcs-media": AliasBinding(
                            provider="gcs", bucket="co-gcs-media", prefix="media"
                        )
                    }
                )
            ),
            writers=writers if writers is not None else {"gcs-media": self.writer},
            analysis=Analysis(
                store=self.store,
                seed=seed or SeedIndex({}),
                copier=self.copier,
                source_md5=source_md5,
                store_key=lambda d: f"blobs/{d}.bin",
                timeout_seconds=30,
            ),
            kept=(
                Kept(
                    writer=self.kept_writer,
                    bucket="co-gcs-example-permanent",
                    key_for=lambda d: f"blobs/{d}.bin",
                )
                if kept_wired
                else None
            ),
            scratch_dir=self.scratch,
            deadline_seconds=deadline,
            complete=complete,
            stop=self.stop,
            tools=Tools(run=self.tools.run, probe=self.tools.probe, versions=self.tools.versions),
        )

    @property
    def outcome(self) -> MediaOutcome:
        assert len(self.published) == 1
        return self.published[0][1]

    def by_output(self):
        return {o.output: o for o in self.outcome.outputs}


# TVW through Invintus.


async def test_a_tvw_command_stores_all_four_outputs(tmp_path):
    h = Harness(tmp_path)

    await h.handle(_command())

    out = h.by_output()
    assert {o: r.status for o, r in out.items()} == dict.fromkeys(
        ["full", "audio_track", "audio_rendition", ANALYSIS], "stored"
    )
    assert out["full"].method == "fetched" and out["full"].source_sha256 == sha(MP4)
    assert out["full"].uri == f"gs://co-gcs-media/media/orgs/x/events/full-{sha(MP4)}.mp4"
    assert out["audio_track"].method == "stream_copy" and out["audio_track"].source_sha256 == sha(
        MP4
    )
    assert out["audio_track"].uri.endswith(".m4a")
    assert out["audio_rendition"].method == "fetched" and out[
        "audio_rendition"
    ].content_fingerprint == sha(MP3)
    assert (
        out["audio_rendition"].uri
        == f"gs://co-gcs-media/media/orgs/x/events/audio_rendition-{sha(MP3)}.mp3"
    )
    # The analysis copy comes from the rendition when one is published (archiver#410 §3).
    assert out[ANALYSIS].method == "encoded" and out[ANALYSIS].source_sha256 == sha(MP3)
    assert out[ANALYSIS].uri.startswith("gs://co-gcs-example-permanent/blobs/")
    assert [f.via for f in h.outcome.fetched] == ["invintus", "invintus"]
    assert h.outcome.tools["libopus"] == "libopus 1.4"


async def test_the_destinations_object_options_reach_every_kept_output(tmp_path):
    """replicate's three, read by name; anything else in the opaque dict is never sent (#362)."""
    h = Harness(tmp_path)
    command = _command(
        object_options={"storage_class": "COLDLINE", "cache_control": "no-store", "acl": "x"}
    )

    await h.handle(command)

    expected = {
        "cache_control": "no-store",
        "content_disposition": None,
        "storage_class": "COLDLINE",
    }
    assert len(h.writer.options) == 3
    assert all(options == expected for options in h.writer.options.values())


async def test_the_watch_page_is_never_fetched(tmp_path):
    h = Harness(tmp_path)

    await h.handle(_command())

    assert not any("tvw.org" in r for r in h.origin.requests)
    assert h.origin.requests[0] == "POST api.v3.invintus.com/v2/Event/getDetailed"


async def test_fetched_entries_carry_integer_microseconds(tmp_path):
    h = Harness(tmp_path)

    await h.handle(_command())

    mp3 = h.outcome.fetched[0]
    assert mp3.url == "https://m-download.invintus.com/9375922947/h4sh_audio.mp3"
    assert (mp3.container_start_us, mp3.duration_us) == (25_057, 7_213_440_000)
    assert mp3.media_type == "audio/mpeg" and mp3.size_bytes == len(MP3)


async def test_analysis_alone_fetches_only_the_mp3(tmp_path):
    h = Harness(tmp_path)

    await h.handle(_command(outputs=[ANALYSIS]))

    assert not any(r.endswith(".mp4") for r in h.origin.requests)
    assert h.by_output()[ANALYSIS].status == "stored"
    assert h.writer.writes == {}


async def test_a_video_over_the_ceiling_still_stores_the_rendition_and_the_analysis_copy(tmp_path):
    """archiver#410 §5's 14-hour hearing: full and audio_track fail, the MP3's outputs store."""
    h = Harness(tmp_path, max_bytes=len(MP3) + 1)

    await h.handle(_command())

    out = h.by_output()
    assert out["full"].reason == out["audio_track"].reason == MediaReason.MEDIA_TOO_LARGE
    assert out["audio_rendition"].status == out[ANALYSIS].status == "stored"
    assert h.outcome.stored


async def test_no_published_rendition_is_not_applicable_and_the_video_feeds_the_analysis(tmp_path):
    h = Harness(tmp_path, origin=Origin({"/9375922947/h4sh_audio.mp3": 404}))

    await h.handle(_command())

    out = h.by_output()
    assert out["audio_rendition"].status == "not_applicable"
    assert out["audio_rendition"].reason == MediaReason.NO_RENDITION
    assert out[ANALYSIS].source_sha256 == sha(MP4)


async def test_a_held_invintus_host_closes_the_command_without_a_request(tmp_path):
    h = Harness(tmp_path)
    HoldBook(h.holds).hold("api.v3.invintus.com", status=429, detail="earlier")

    with pytest.raises(PermanentMediaError) as caught:
        await h.handle(_command())

    assert caught.value.reason == MediaReason.ORIGIN_REFUSED
    assert h.origin.requests == []


async def test_a_held_download_host_fails_every_output_with_origin_refused(tmp_path):
    h = Harness(tmp_path)
    HoldBook(h.holds).hold("m-download.invintus.com", status=503, detail="earlier")

    await h.handle(_command())

    assert {r.reason for r in h.outcome.outputs} == {MediaReason.ORIGIN_REFUSED}
    assert not h.outcome.stored


# YouTube.

YT_INFO = {
    "id": "dQw4w9WgXcQ",
    "requested_formats": [
        {"format_id": "248", "ext": "webm", "vcodec": "vp9", "acodec": "none"},
        {"format_id": "251", "ext": "webm", "vcodec": "none", "acodec": "opus"},
    ],
}


async def test_a_youtube_command_remuxes_full_and_keeps_bestaudio_verbatim(tmp_path):
    tools = FakeTools(info=YT_INFO, yt_bodies={"248": b"vp9-video", "251": b"opus-audio"})
    h = Harness(tmp_path, tools=tools)

    await h.handle(_command(url=YT))

    out = h.by_output()
    assert out["full"].method == "remux" and out["full"].media_type == "video/webm"
    assert out["full"].source_sha256 == sha(b"vp9-video")
    assert out["audio_track"].method == "fetched" and out["audio_track"].content_fingerprint == sha(
        b"opus-audio"
    )
    assert out["audio_track"].uri.endswith(".webm")
    assert out["audio_rendition"].reason == MediaReason.NO_RENDITION
    assert out[ANALYSIS].source_sha256 == sha(b"opus-audio")
    assert {f.via for f in h.outcome.fetched} == {"youtube"}


async def test_youtube_analysis_alone_downloads_only_the_audio(tmp_path):
    tools = FakeTools(info=YT_INFO, yt_bodies={"251": b"opus-audio"})
    h = Harness(tmp_path, tools=tools)

    await h.handle(_command(url=YT, outputs=[ANALYSIS]))

    downloads = [a for a in tools.argvs if "--load-info-json" in a]
    assert [a[a.index("-f") + 1] for a in downloads] == ["251"]


async def test_a_seeded_youtube_source_is_adopted_not_encoded(tmp_path):
    """Gate B's digests carry into production (archiver#410 §8)."""
    tools = FakeTools(info=YT_INFO, yt_bodies={"251": b"opus-audio"})
    seed = SeedIndex.load(_seed_file(tmp_path, sha(b"opus-audio"), len(b"opus-audio")))
    h = Harness(tmp_path, tools=tools, seed=seed)

    await h.handle(_command(url=YT, outputs=[ANALYSIS]))

    result = h.by_output()[ANALYSIS]
    assert result.method == "adopted"
    assert result.content_fingerprint == "c" * 64
    assert result.uri == f"gs://co-gcs-example-permanent/blobs/{'c' * 64}.bin"
    assert h.copier.effects[0].blob_name == f"blobs/{'c' * 64}.bin"
    assert not any(a[0] == "ffmpeg" for a in tools.argvs)


BOT = "ERROR: [youtube] dQw4w9WgXcQ: Sign in to confirm you\u2019re not a bot. Use --cookies"


async def test_a_bot_challenge_holds_youtube_and_the_next_command_runs_no_yt_dlp(tmp_path):
    """#384's done-when, end to end: the first command holds, the second never asks."""
    first = Harness(tmp_path, tools=FakeTools(yt_error=BOT))

    await first.handle(_command(url=YT))

    assert {r.reason for r in first.outcome.outputs if r.status == "failed"} == {
        MediaReason.ORIGIN_REFUSED
    }
    assert (first.holds / "www.youtube.com").is_file()
    tools = FakeTools(info=YT_INFO, yt_bodies={"248": b"v", "251": b"a"})
    second = Harness(tmp_path, tools=tools)

    await second.handle(_command(url=YT))

    assert {r.reason for r in second.outcome.outputs if r.status == "failed"} == {
        MediaReason.ORIGIN_REFUSED
    }
    assert not second.outcome.stored
    assert not any(any("yt_dlp" in a for a in argv) for argv in tools.argvs)


async def test_a_youtube_hold_leaves_tvw_alone(tmp_path):
    h = Harness(tmp_path)
    HoldBook(h.holds).hold("www.youtube.com", status=0, detail="earlier")

    await h.handle(_command())

    assert h.by_output()[ANALYSIS].status == "stored"


def _seed_file(tmp_path, raw_sha, raw_bytes):
    path = tmp_path / "seed.json"
    path.write_text(
        json.dumps(
            {
                "version": 1,
                "recipe": ANALYSIS,
                "bucket": "co-gcs-example-permanent",
                "entries": {
                    raw_sha: {
                        "raw_bytes": raw_bytes,
                        "analysis_key": "staging/gate-b/acquired/p/analysis.opus",
                        "analysis_sha256": "c" * 64,
                        "analysis_md5": "bWQ1",
                        "analysis_bytes": 77,
                    }
                },
            }
        )
    )
    return path


async def test_a_youtube_bot_challenge_fails_every_output(tmp_path):
    class Bot(FakeTools):
        async def run(self, argv, **kwargs):
            raise ToolError("ERROR: Sign in to confirm you're not a bot")

    h = Harness(tmp_path, tools=Bot())

    await h.handle(_command(url=YT))

    assert {r.reason for r in h.outcome.outputs if r.output != "audio_rendition"} == {
        MediaReason.ORIGIN_REFUSED  # and YouTube is held (#384)
    }
    # CR 8: YouTube never publishes a rendition, whether or not extraction worked.
    rendition = h.by_output()["audio_rendition"]
    assert (rendition.status, rendition.reason) == ("not_applicable", MediaReason.NO_RENDITION)
    assert not h.outcome.stored


# Plain HTTP.


async def test_an_audio_file_over_http_has_no_separate_track(tmp_path):
    origin = Origin({"/hearing.mp3": MP3})
    tools = FakeTools(probes={"single": PROBES["rendition.mp3"]})
    h = Harness(tmp_path, origin=origin, tools=tools)

    await h.handle(_command(url="https://example.org/hearing.mp3"))

    out = h.by_output()
    assert out["full"].method == "fetched" and out["full"].uri.endswith(".mp3")
    assert out["audio_track"].reason == MediaReason.SOURCE_IS_AUDIO
    assert out["audio_rendition"].reason == MediaReason.NO_RENDITION
    assert out[ANALYSIS].status == "stored"
    assert [f.via for f in h.outcome.fetched] == ["http"]


async def test_a_page_over_http_is_unsupported(tmp_path):
    origin = Origin({"/page": b"<html>"}, content_types={"/page": "text/html"})
    h = Harness(tmp_path, origin=origin)

    await h.handle(_command(url="https://example.org/page", outputs=[ANALYSIS]))

    assert h.by_output()[ANALYSIS].reason == MediaReason.UNSUPPORTED_SOURCE
    assert not h.outcome.stored


async def test_bytes_ffprobe_cannot_read_are_media_unreadable(tmp_path):
    class Unreadable(FakeTools):
        async def probe(self, path):
            raise ToolError("ffprobe exited 1: Invalid data found")

    h = Harness(tmp_path, origin=Origin({"/x.mp3": b"junk"}), tools=Unreadable())

    await h.handle(_command(url="https://example.org/x.mp3", outputs=[ANALYSIS]))

    assert h.by_output()[ANALYSIS].reason == MediaReason.MEDIA_UNREADABLE
    assert h.outcome.fetched == []


async def test_an_encode_that_fails_fails_only_its_output(tmp_path):
    h = Harness(tmp_path, tools=FakeTools(fail={"analysis.ogg"}))

    await h.handle(_command())

    out = h.by_output()
    assert out[ANALYSIS].reason == MediaReason.MEDIA_UNREADABLE
    assert out["full"].status == "stored"


# Refusals, before anything is fetched.


@pytest.mark.parametrize(
    ("command", "reason"),
    [
        (_command(alias="gcs-elsewhere"), MediaReason.ALIAS_UNKNOWN),
        (_command(provider="gdrive"), MediaReason.PROVIDER_DISABLED),
        (
            _command(stems={"full": "../escape", "audio_track": "a", "audio_rendition": "b"}),
            MediaReason.INVALID_DESTINATION,
        ),
        (
            _command(stems={"full": "a/b%2Fc", "audio_track": "a", "audio_rendition": "b"}),
            MediaReason.INVALID_DESTINATION,
        ),
        (_command(url="https://drive.google.com/file/d/1/view"), MediaReason.ALIAS_UNKNOWN),
        (_command(url="https://tvw.org/video/some-hearing/"), MediaReason.UNSUPPORTED_SOURCE),
        (_command(outputs=["thumbnail"]), MediaReason.INVALID_REQUEST_OPTIONS),
        (_command(keep=True, storage_class="GLACIER"), MediaReason.INVALID_REQUEST_OPTIONS),
        (_command(storage_class="COLDLINE"), MediaReason.INVALID_REQUEST_OPTIONS),
    ],
)
async def test_a_refused_command_costs_no_request(tmp_path, command, reason):
    h = Harness(tmp_path)

    with pytest.raises(PermanentMediaError) as caught:
        await h.handle(command)

    assert caught.value.reason == reason
    assert h.origin.requests == []
    assert h.published == []


@pytest.mark.parametrize("option", GCS_OPTIONS)
@pytest.mark.parametrize("value", [["no-store"], 86400, True], ids=["list", "int", "bool"])
async def test_an_object_option_that_is_not_a_string_refuses_the_command(tmp_path, option, value):
    """Refused as media's own error, before a request, a scratch directory or a write (#380)."""
    h = Harness(tmp_path)

    with pytest.raises(PermanentMediaError) as caught:
        await h.handle(_command(object_options={option: value}))

    assert caught.value.reason == MediaReason.INVALID_DESTINATION
    assert h.origin.requests == [] and h.published == []
    assert not h.scratch.exists()
    assert h.writer.writes == {} and h.kept_writer.writes == {}
    detail = str(caught.value)
    assert option in detail and type(value).__name__ in detail
    assert "no-store" not in detail and "86400" not in detail and "True" not in detail


async def test_a_null_object_option_is_absent_and_an_unknown_one_ignored(tmp_path):
    h = Harness(tmp_path)

    await h.handle(_command(object_options={**dict.fromkeys(GCS_OPTIONS), "acl": ["x"]}))

    assert len(h.writer.options) == 3
    assert all(options == dict.fromkeys(GCS_OPTIONS) for options in h.writer.options.values())


async def test_an_alias_with_no_writer_is_provider_disabled(tmp_path):
    h = Harness(tmp_path, writers={})

    with pytest.raises(PermanentMediaError) as caught:
        await h.handle(_command())

    assert caught.value.reason == MediaReason.PROVIDER_DISABLED


# The deadline and the stop.


async def test_the_deadline_closes_the_command_with_what_it_has(tmp_path, monkeypatch):
    deadline = Deadline(monkeypatch)

    class Overrunning(FakeTools):
        async def hung(self):
            deadline.expire()
            await super().hung()

    h = Harness(tmp_path, tools=Overrunning(hang=True), deadline=deadline.SECONDS)

    await h.handle(_command())

    out = h.by_output()
    # The MP3 was fetched; the encode hung past the deadline.
    assert out["audio_rendition"].status == "stored"
    assert out[ANALYSIS].reason == MediaReason.DEADLINE_EXCEEDED
    assert out["full"].reason == MediaReason.DEADLINE_EXCEEDED
    assert not (h.scratch / "01JMEDIA").exists()


async def _hung_in_encode(h, *commands):
    """Start each command and return its task once all are past the download, in the encode.

    Waits on that state, never a fixed time: a GC pause outlasts any short sleep (#431).
    A handler that ends early ends the wait, so its own error is the one the test shows.
    """
    handling = [asyncio.create_task(h.handle(c)) for c in commands]

    def encoding():
        return sum(argv[-1].endswith("analysis.ogg") for argv in h.tools.argvs)

    async with asyncio.timeout(5):
        while encoding() < len(commands) and not any(t.done() for t in handling):  # noqa: ASYNC110
            await asyncio.sleep(0.01)
    return handling


async def _stopped_mid_encode(h, command):
    (task,) = await _hung_in_encode(h, command)
    h.stop.set()
    with pytest.raises(TransientMediaError, match="stopping"):
        await task


async def test_a_stop_leaves_the_command_pending_with_no_fact(tmp_path):
    h = Harness(tmp_path, tools=FakeTools(hang=True))

    await _stopped_mid_encode(h, _command())

    assert h.published == []
    # Kept for the resume (#371): the boot pass hands the command back at once.
    workdir = h.scratch / "01JMEDIA"
    assert (workdir / "rendition.mp3").read_bytes() == MP3


async def test_a_stop_with_n_commands_in_flight_keeps_each_scratch_inside_the_grace(tmp_path):
    """#370: one stop, N loops' commands; each stays pending with its own kept scratch."""
    h = Harness(tmp_path, tools=FakeTools(hang=True))
    ids = ["01JMEDIA-A", "01JMEDIA-B", "01JMEDIA-C"]
    commands = [_command().model_copy(update={"command_id": i}) for i in ids]
    handling = await _hung_in_encode(h, *commands)
    loop = asyncio.get_running_loop()
    stopped_at = loop.time()
    h.stop.set()

    results = await asyncio.gather(*handling, return_exceptions=True)

    assert loop.time() - stopped_at < CANCEL_GRACE_SECONDS
    assert all(isinstance(r, TransientMediaError) for r in results), results
    assert h.published == []
    for command_id in ids:
        assert (h.scratch / command_id / "rendition.mp3").read_bytes() == MP3


async def test_a_redelivery_resumes_from_what_the_stop_kept(tmp_path):
    """#371: the finished MP3 is re-hashed, not fetched; Invintus is asked again."""
    h = Harness(tmp_path, tools=FakeTools(hang=True))
    await _stopped_mid_encode(h, _command())
    first = list(h.origin.requests)
    h.origin.requests.clear()
    h.tools.hang = False
    h.stop.clear()

    await h.handle(_command())

    assert "GET m-download.invintus.com/9375922947/h4sh_audio.mp3" in first
    assert h.origin.requests == [
        "POST api.v3.invintus.com/v2/Event/getDetailed",
        "GET m-download.invintus.com/9375922947/h4sh.mp4",
    ]
    assert h.by_output()["audio_rendition"].status == "stored"
    assert not (h.scratch / "01JMEDIA").exists()  # a published fact clears it


async def test_a_cancelled_handler_keeps_its_scratch(tmp_path):
    h = Harness(tmp_path, tools=FakeTools(hang=True))
    (task,) = await _hung_in_encode(h, _command())
    task.cancel()

    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(task, timeout=5)

    assert (h.scratch / "01JMEDIA" / "rendition.mp3").read_bytes() == MP3


async def test_a_transient_failure_with_no_stop_deletes_the_scratch(tmp_path):
    """Kept only on a stop: a reclaim 4 h 10 m away would sit on it beside new commands."""
    h = Harness(tmp_path, origin=Origin({"/hearing.mp4": 502}))

    with pytest.raises(TransientMediaError):
        await h.handle(_command(url="https://example.org/hearing.mp4", outputs=["full"]))

    assert not (h.scratch / "01JMEDIA").exists()


async def test_the_command_directory_is_private_and_marked_each_delivery(tmp_path):
    """0700: an upload session kept there authorizes the upload by itself."""
    h = Harness(tmp_path, tools=FakeTools(hang=True))
    await _stopped_mid_encode(h, _command())

    workdir = h.scratch / "01JMEDIA"
    assert stat.S_IMODE(workdir.stat().st_mode) == 0o700
    assert (workdir / STARTED_MARKER).exists()


async def test_each_upload_keeps_its_session_beside_its_file(tmp_path):
    h = Harness(tmp_path)

    await h.handle(_command(outputs=["audio_rendition"]))

    (name,) = h.writer.writes
    session_file = h.writer.session_files[name]
    assert session_file.parent == h.scratch / "01JMEDIA"
    assert session_file.name == "rendition.mp3.upload.json"


async def test_nothing_stored_still_publishes_with_the_outputs(tmp_path):
    h = Harness(tmp_path, max_bytes=1)

    await h.handle(_command())

    assert not h.outcome.stored
    assert {r.reason for r in h.outcome.outputs} == {MediaReason.MEDIA_TOO_LARGE}


async def test_a_timeout_inside_the_work_is_not_the_deadline(tmp_path):
    """CR 1: only the deadline's own expiry reads as ``deadline_exceeded``."""

    class Raising(FakeTools):
        async def run(self, argv, **kwargs):
            raise TimeoutError("a library's own timeout")

    h = Harness(tmp_path, tools=Raising())

    with pytest.raises(TimeoutError, match="library"):
        await h.handle(_command(outputs=[ANALYSIS]))

    assert h.published == []


async def test_a_version_probe_that_fails_reports_unknown_and_carries_on(tmp_path):
    """CR 2: the versions describe the fact; asking for them never fails the command."""

    class NoVersions(FakeTools):
        async def versions(self):
            raise ToolError("yt-dlp: No module named yt_dlp")

    h = Harness(tmp_path, tools=NoVersions())

    await h.handle(_command(outputs=["audio_rendition"]))

    assert h.outcome.tools == {"ffmpeg": "unknown", "libopus": "unknown", "yt-dlp": "unknown"}
    assert h.outcome.stored


async def test_the_versions_are_asked_once_per_worker(tmp_path):
    tools = FakeTools()
    calls = []
    real = tools.versions

    async def counted():
        calls.append(1)
        return await real()

    tools.versions = counted
    h = Harness(tmp_path, tools=tools)

    await h.handle(_command(outputs=["audio_rendition"]))
    await h.handle(_command(outputs=["audio_rendition"]))

    assert len(calls) == 1
    assert h.published[1][1].tools["ffmpeg"] == "6.1.1-3ubuntu5"


async def test_a_stop_returns_even_when_the_work_ignores_its_cancel(tmp_path, monkeypatch):
    """CR 3: the stop path waits a bounded grace for the work, never forever."""
    monkeypatch.setattr("src.worker.media.CANCEL_GRACE_SECONDS", 0.2)

    class Stubborn(FakeTools):
        async def hung(self):
            try:
                await super().hung()
            except asyncio.CancelledError:
                await super().hung()  # so a wait with no grace meets the timeout below

    h = Harness(tmp_path, tools=Stubborn(hang=True))
    (task,) = await _hung_in_encode(h, _command(outputs=[ANALYSIS]))
    h.stop.set()

    with pytest.raises(TransientMediaError, match="stopping"):
        await asyncio.wait_for(task, timeout=5)
    assert h.published == []


async def test_the_handler_itself_cancelled_is_not_swallowed(tmp_path):
    """CR 3: cancelling the handler (the loop's shutdown) propagates out of it."""
    h = Harness(tmp_path, tools=FakeTools(hang=True))
    (task,) = await _hung_in_encode(h, _command(outputs=[ANALYSIS]))
    task.cancel()

    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(task, timeout=5)
    assert h.published == []


async def test_a_cancelled_handler_waits_for_the_work_before_returning(tmp_path):
    """CR 19: the work unwinds before the handler does, so nothing writes after it."""
    unwound = []

    class Slow(FakeTools):
        async def hung(self):
            try:
                await super().hung()
            except asyncio.CancelledError:
                await asyncio.sleep(0.2)  # a subprocess being killed and reaped
                unwound.append(True)
                raise

    h = Harness(tmp_path, tools=Slow(hang=True))
    (task,) = await _hung_in_encode(h, _command(outputs=[ANALYSIS]))
    task.cancel()

    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(task, timeout=5)
    assert unwound == [True]
    assert (h.scratch / "01JMEDIA").is_dir()  # and keeps it for the resume (#371)


@pytest.mark.parametrize("url", ["https://example.org/hearing.mp4", YT])
async def test_a_rendition_alone_from_a_platform_with_none_fetches_nothing(tmp_path, url):
    """CR 4: only Invintus publishes a separate audio download; nothing to fetch for it."""
    tools = FakeTools(info=YT_INFO)
    h = Harness(tmp_path, origin=Origin({"/hearing.mp4": MP4}), tools=tools)

    await h.handle(_command(url=url, outputs=["audio_rendition"]))

    out = h.by_output()["audio_rendition"]
    assert (out.status, out.reason) == ("not_applicable", MediaReason.NO_RENDITION)
    assert h.origin.requests == [] and tools.argvs == []
    assert h.outcome.fetched == []


async def test_a_lookup_naming_only_the_audio_fails_the_video_outputs(tmp_path):
    """CR 15: ``audioDownload`` with no thumbnail names no video."""
    origin = Origin({"/9375922947/named_audio.mp3": MP3})
    origin.detail = {
        "eventStatus": "published",
        "audioDownload": "https://m-download.invintus.com/9375922947/named_audio.mp3",
    }
    h = Harness(tmp_path, origin=origin)

    await h.handle(_command())

    out = h.by_output()
    assert out["audio_rendition"].status == "stored"
    assert out[ANALYSIS].status == "stored"
    assert out["full"].reason == MediaReason.EXTRACTOR_FAILED
    assert out["audio_track"].reason == MediaReason.EXTRACTOR_FAILED


# Keeping the originals (#388): permanent first, then the destination by server-side copy.

KEPT_OUTPUTS = ("full", "audio_track", "audio_rendition")


async def test_without_the_opt_in_nothing_is_kept_and_the_path_is_todays(tmp_path):
    h = Harness(tmp_path)

    await h.handle(_command())

    assert h.kept_writer.writes == {}
    assert h.writer.copies == {}
    assert len(h.writer.writes) == 3
    assert {o.kept_uri for o in h.outcome.outputs} == {None}


async def test_each_kept_output_lands_in_the_permanent_store_then_at_the_destination(tmp_path):
    """Uploaded once, to uri_for's layout; the destination is a server-side copy of it."""
    h = Harness(tmp_path)

    await h.handle(_command(keep=True))

    out = h.by_output()
    assert h.writer.writes == {}, "the destination is copied, never uploaded"
    for output in KEPT_OUTPUTS:
        result = out[output]
        digest = result.content_fingerprint
        assert result.status == "stored"
        assert result.kept_uri == h.store.uri_for(digest)
        assert h.kept_writer.writes[f"blobs/{digest}.bin"][1] == result.media_type
        dest_key = result.uri.removeprefix("gs://co-gcs-media/")
        source_bucket, source_name, content_type, _ = h.writer.copies[dest_key]
        assert (source_bucket, source_name) == ("co-gcs-example-permanent", f"blobs/{digest}.bin")
        assert content_type == result.media_type
    # The analysis copy is in the permanent store already: it gets no kept_uri.
    assert out[ANALYSIS].kept_uri is None


async def test_a_deadline_during_the_copy_still_reports_what_was_kept(tmp_path, monkeypatch):
    """Review finding 1: the permanent copy exists, so its output says so, copied or not."""
    deadline = Deadline(monkeypatch)
    h = Harness(tmp_path, deadline=deadline.SECONDS)

    async def hang(*args, **kwargs):
        deadline.expire()
        await asyncio.sleep(3600)

    h.writer.copy_if_absent = hang

    await h.handle(_command(keep=True))

    kept = {f"gs://co-gcs-example-permanent/{name}" for name in h.kept_writer.writes}
    assert kept, "the permanent write ran before the copy hung"
    reported = {o.kept_uri for o in h.outcome.outputs if o.output in KEPT_OUTPUTS} - {None}
    assert reported == kept
    for o in h.outcome.outputs:
        if o.kept_uri is not None:
            assert o.reason == MediaReason.DEADLINE_EXCEEDED


async def test_the_class_rides_the_permanent_write_and_the_destination_keeps_its_own(tmp_path):
    h = Harness(tmp_path)

    await h.handle(
        _command(keep=True, storage_class="COLDLINE", object_options={"storage_class": "STANDARD"})
    )

    assert {o["storage_class"] for o in h.kept_writer.options.values()} == {"COLDLINE"}
    assert {o[3]["storage_class"] for o in h.writer.copies.values()} == {"STANDARD"}


async def test_no_class_writes_at_the_bucket_default(tmp_path):
    h = Harness(tmp_path)

    await h.handle(_command(keep=True))

    assert {o["storage_class"] for o in h.kept_writer.options.values()} == {None}


async def test_the_kept_upload_keeps_its_own_session_beside_its_file(tmp_path):
    h = Harness(tmp_path)

    await h.handle(_command(outputs=["audio_rendition"], keep=True))

    (session_file,) = h.kept_writer.session_files.values()
    assert session_file.name == "rendition.mp3.kept.upload.json"


async def test_a_permanent_store_failure_is_transient_and_files_nothing(tmp_path):
    """Filing first and keeping later would invert the reason the copy exists."""
    h = Harness(tmp_path, kept=FakeWriter("co-gcs-example-permanent", fail=RuntimeError("503")))

    with pytest.raises(TransientMediaError, match="permanent store"):
        await h.handle(_command(outputs=["audio_rendition"], keep=True))

    assert h.writer.copies == {} and h.writer.writes == {}
    assert h.published == []


@pytest.mark.parametrize(
    "refusal",
    [
        FileFailed("refused (403)", reason=MediaReason.PROVIDER_DISABLED),
        FileFailed("refused (400)", reason=MediaReason.INVALID_DESTINATION),
        FileFailed("other bytes", reason=MediaReason.WRITE_CONFLICT),
    ],
)
async def test_a_refused_destination_copy_fails_the_output_and_still_names_the_kept_copy(
    tmp_path, refusal
):
    """The bytes are kept either way, and the issuer must hear so (decision 2)."""
    h = Harness(tmp_path, writers={"gcs-media": FakeWriter(fail=refusal)})

    await h.handle(_command(outputs=["audio_rendition"], keep=True))

    (result,) = h.outcome.outputs
    assert result.status == "failed" and result.reason == refusal.reason
    assert result.kept_uri == h.store.uri_for(sha(MP3))
    assert result.content_fingerprint is None


async def test_the_opt_in_with_only_the_analysis_copy_keeps_nothing_more(tmp_path):
    h = Harness(tmp_path)

    await h.handle(_command(outputs=[ANALYSIS], keep=True))

    assert h.kept_writer.writes == {}
    assert h.by_output()[ANALYSIS].status == "stored"


async def test_no_permanent_writer_retries_a_command_that_asks_to_keep(tmp_path):
    """Built at boot; without it, the opt-in can't be honoured and nothing is fetched."""
    h = Harness(tmp_path, kept_wired=False)

    with pytest.raises(TransientMediaError, match="permanent"):
        await h.handle(_command(keep=True))

    assert h.origin.requests == []


async def test_no_permanent_writer_leaves_a_command_that_keeps_nothing_alone(tmp_path):
    h = Harness(tmp_path, kept_wired=False)

    await h.handle(_command())

    assert len(h.writer.writes) == 3
