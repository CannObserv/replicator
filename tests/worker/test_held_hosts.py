"""A held host refuses fetch, browser fetch and capture (#390).

Through the real loop, handlers and reporters over a fake broker: the refusal is a
terminal fact and an ack with **no** dead-letter entry, and nothing is sent. Every holds
directory is a scratch one, and every origin a fake.
"""

import asyncio
from datetime import UTC, datetime, timedelta

import pytest
from co_core.pure.adapters.bus import streams
from co_core.pure.adapters.bus.envelope import to_wire
from co_core.pure.adapters.bus.streams import dlq_name
from co_core_sync.drivers.blobstore import LocalBlobStore

from src.core.config import get_settings
from src.core.errors import (
    CaptureReason,
    CompletedWithoutBlobError,
    FailureReason,
    TransientError,
    TransientFetchError,
)
from src.storage.sweeper import BlobUsage
from src.worker.browser import NavigationStatusError
from src.worker.capture import build_capture_handler
from src.worker.capture_reporter import build_capture_reporter
from src.worker.handler import build_handler, pace
from src.worker.holds import HoldBook
from src.worker.loop import CAPTURE_SPEC, FETCH_SPEC, Outcome, poll_once
from src.worker.main import run
from src.worker.pacing import HostPacer
from src.worker.reporter import build_failure_reporter
from tests.worker.conftest import (
    GROUP,
    TOPIC,
    FakeFetcher,
    capture_command,
    command,
    decoded_facts,
    fetch_result,
    process_one,
)
from tests.worker.test_capture import FakeRenderer

YOUTUBE = "https://youtu.be/abcdefghijk"
INVINTUS = "https://m-download.invintus.com/1/a.mp3"
PATHS = ["fetch", "browser", "capture"]


@pytest.fixture
def holds(tmp_path) -> HoldBook:
    return HoldBook(tmp_path / "holds")


class Path_:
    """One of the three paths, with its fakes: what it sent, and how to run a command."""

    def __init__(self, kind, client, tmp_path, holds, pacer=None, answer=None, stop=None):
        self.kind, self.client = kind, client
        self.pacer = pacer or HostPacer(0.0)
        self.http, self.browser = FakeFetcher(answer), FakeFetcher(answer)
        refused = None if answer is None else NavigationStatusError(answer.status_code)
        self.renderer = FakeRenderer(refused)
        store = LocalBlobStore(tmp_path / "blobs", touch_on_rereference=True)
        stop = stop or asyncio.Event()
        if kind == "capture":

            async def complete(command, captured):
                return None

            self.handler = build_capture_handler(
                renderer=self.renderer,
                store=store,
                settings=get_settings(),
                pacer=self.pacer,
                holds=holds,
                usage=BlobUsage(),
                ceiling_bytes=None,
                complete=complete,
                stop=stop,
            )
            self.spec, self.facts = CAPTURE_SPEC, streams.CONTENT_ARTIFACTS
            self.reporter = build_capture_reporter(client=client)
        else:
            self.handler = build_handler(
                fetcher=self.http,
                browser_fetcher=self.browser,
                store=store,
                client=client,
                settings=get_settings(),
                pacer=self.pacer,
                holds=holds,
                stop=stop,
            )
            self.spec, self.facts = FETCH_SPEC, streams.CONTENT_BLOBS
            self.reporter = build_failure_reporter(client=client)

    def command(self, command_id: str, url: str):
        if self.kind == "capture":
            return capture_command(command_id, url)
        return command(command_id, url, render="browser" if self.kind == "browser" else None)

    @property
    def sent(self) -> int:
        """Requests this path made of its origin."""
        return len(self.http.urls) + len(self.browser.urls) + len(self.renderer.requests)


@pytest.fixture
def path(fake_redis, tmp_path, holds):
    def build(kind, **kwargs) -> Path_:
        return Path_(kind, fake_redis, tmp_path, holds, **kwargs)

    return build


async def _close(path: Path_, consumer, settings, command_id: str, url: str) -> Outcome:
    """One command through the loop, as production closes it."""
    await path.client.xadd(TOPIC, to_wire(path.command(command_id, url)))
    (message,) = await poll_once(path.client, consumer, settings, group=GROUP)
    return await process_one(
        path.client,
        consumer,
        settings,
        message,
        path.handler,
        reporter=path.reporter,
        spec=path.spec,
    )


# --------------------------------------------------------------------------- the refusal


@pytest.mark.parametrize("kind", PATHS)
async def test_a_held_host_closes_the_command_and_nothing_is_sent(
    path, kind, holds, fake_redis, consumer, settings
):
    """The done-when: a terminal fact, an ack, the dedupe key, no DLQ entry, no request."""
    holds.hold("m-download.invintus.com", status=429, detail="earlier")
    under_test = path(kind)

    outcome = await _close(under_test, consumer, settings, "cmd-held", INVINTUS)

    assert outcome is Outcome.COMPLETED_WITHOUT_BLOB
    assert under_test.sent == 0
    (fact,) = await decoded_facts(fake_redis, under_test.facts)
    assert (fact.command_id, fact.reason, fact.terminal) == ("cmd-held", "origin_refused", True)
    # Nothing was sent, so no status: Watcher records it as the origin's answer.
    assert (fact.status_code, fact.attempts) == (None, None)
    assert "m-download.invintus.com is held since" in fact.detail
    assert await fake_redis.xlen(dlq_name(TOPIC)) == 0
    assert (await fake_redis.xpending(TOPIC, GROUP))["pending"] == 0
    assert await fake_redis.exists(under_test.spec.dedupe_key("cmd-held"))


@pytest.mark.parametrize("kind", PATHS)
async def test_removing_the_file_lets_the_next_command_through(
    path, kind, holds, consumer, settings
):
    """The same handler, no restart: the book is read on every request."""
    holds.hold("m-download.invintus.com", status=429, detail="earlier")
    under_test = path(kind)
    await _close(under_test, consumer, settings, "cmd-1", INVINTUS)

    holds.file_for("m-download.invintus.com").unlink()

    assert await _close(under_test, consumer, settings, "cmd-2", INVINTUS) is Outcome.ACKED
    assert under_test.sent == 1


@pytest.mark.parametrize("kind", PATHS)
async def test_a_timed_hold_lets_the_next_command_through_once_it_ends(
    path, kind, holds, consumer, settings, monkeypatch
):
    """#446, with nothing removed and no restart; until then the fact says when to ask."""
    now = [datetime(2027, 1, 4, 12, 0, tzinfo=UTC)]
    monkeypatch.setattr(holds, "_clock", lambda: now[0])
    holds.hold("m-download.invintus.com", status=503, detail="earlier", temporary=True)
    under_test = path(kind)

    with pytest.raises(CompletedWithoutBlobError, match="held until 2027-01-04T13:00:00"):
        await under_test.handler(under_test.command("cmd-1", INVINTUS))
    assert under_test.sent == 0

    now[0] += timedelta(hours=1)

    assert await _close(under_test, consumer, settings, "cmd-2", INVINTUS) is Outcome.ACKED
    assert under_test.sent == 1


@pytest.mark.parametrize("name", ["www.youtube.com", "youtube.com", "m.youtube.com", "youtu.be"])
@pytest.mark.parametrize("kind", PATHS)
async def test_one_youtube_hold_refuses_all_four_names(path, kind, holds, name):
    holds.hold("www.youtube.com", status=0, detail="yt-dlp reported 'not a bot'")
    under_test = path(kind)

    with pytest.raises(CompletedWithoutBlobError, match="www.youtube.com is held"):
        await under_test.handler(under_test.command("cmd-1", f"https://{name}/watch?v=x"))

    assert under_test.sent == 0


@pytest.mark.parametrize("kind", PATHS)
async def test_another_hosts_hold_changes_nothing(path, kind, holds):
    holds.hold("www.youtube.com", status=0, detail="x")
    under_test = path(kind)

    await under_test.handler(under_test.command("cmd-1", "https://example.test/a"))

    assert under_test.sent == 1


@pytest.mark.parametrize(
    ("kind", "reason"),
    [
        ("fetch", FailureReason.ORIGIN_REFUSED),
        ("browser", FailureReason.ORIGIN_REFUSED),
        ("capture", CaptureReason.ORIGIN_REFUSED),
    ],
)
async def test_each_stream_refuses_in_its_own_vocabulary(path, kind, reason, holds):
    holds.hold("www.youtube.com", status=0, detail="x")
    under_test = path(kind)

    with pytest.raises(CompletedWithoutBlobError) as caught:
        await under_test.handler(under_test.command("cmd-1", YOUTUBE))

    assert caught.value.reason is reason


async def test_a_refusal_leaves_a_warning_an_operator_can_act_on(path, holds, caplog):
    """No dead-letter entry records it, so this line does."""
    holds.hold("www.youtube.com", status=429, detail="x")
    under_test = path("fetch")

    with caplog.at_level("WARNING"), pytest.raises(CompletedWithoutBlobError):
        await under_test.handler(under_test.command("cmd-1", YOUTUBE))

    (line,) = [r for r in caplog.records if r.name == "src.worker.handler"]
    assert line.levelname == "WARNING"
    assert (line.command_id, line.url, line.host) == ("cmd-1", YOUTUBE, "www.youtube.com")
    assert line.held_since == holds.held("youtu.be").held_at
    assert line.hold_status == 429
    assert line.held_until is None
    assert line.hold_file == str(holds.file_for("youtu.be"))


# --------------------------------------------------------------------------- against the pacer


@pytest.mark.parametrize("kind", PATHS)
async def test_a_held_host_is_refused_at_once_never_parked_or_stamped(path, kind, holds, clock):
    """Escalated past the park bound, it would otherwise wait in the PEL to be refused later."""
    pacer = HostPacer(600.0, clock=clock)
    pacer.record(INVINTUS)
    holds.hold("m-download.invintus.com", status=429, detail="earlier")
    clock.advance(100.0)
    under_test = path(kind, pacer=pacer)

    with pytest.raises(CompletedWithoutBlobError):
        await under_test.handler(under_test.command("cmd-1", INVINTUS))

    # Not stamped: the origin got no request to be spaced from.
    assert pacer.wait_seconds(INVINTUS) == pytest.approx(500.0)


async def test_a_hold_set_during_the_wait_refuses_the_waiting_command(holds):
    """Another command's refusal can land while this one waits its turn."""
    pacer = HostPacer(0.1)
    url = "https://example.test/a"
    pacer.record(url)
    waiting = asyncio.ensure_future(
        pace(
            pacer,
            command("cmd-1", url),
            holds=holds,
            held_reason=FailureReason.ORIGIN_REFUSED,
            stop=asyncio.Event(),
            park_above_seconds=5.0,
        )
    )
    await asyncio.sleep(0.02)
    assert not waiting.done()

    holds.hold("example.test", status=429, detail="set meanwhile")

    with pytest.raises(CompletedWithoutBlobError):
        await waiting


@pytest.mark.parametrize("kind", PATHS)
async def test_a_hold_that_cannot_be_read_parks_the_command(
    path, kind, holds, tmp_path, fake_redis, consumer, settings
):
    """Not sent, not lost: unhandled, the error would dead-letter every fetch at the ceiling.
    A holds path that is a file fails for root as well, where a mode would not."""
    (tmp_path / "holds").write_text("")
    under_test = path(kind)

    outcome = await _close(under_test, consumer, settings, "cmd-1", "https://example.test/a")

    assert outcome is Outcome.RETRY
    assert under_test.sent == 0
    assert await fake_redis.xlen(under_test.facts) == 0
    assert (await fake_redis.xpending(TOPIC, GROUP))["pending"] == 1


async def test_the_unreadable_hold_is_named_in_the_error(path, tmp_path):
    (tmp_path / "holds").write_text("")
    under_test = path("fetch")

    with pytest.raises(TransientFetchError, match="can't read the hold for example.test"):
        await under_test.handler(under_test.command("cmd-1", "https://example.test/a"))


# --------------------------------------------------------------------------- never set here


@pytest.mark.parametrize("status", [429, 503])
@pytest.mark.parametrize("url", [INVINTUS, "https://www.youtube.com/watch?v=x"])
@pytest.mark.parametrize("kind", PATHS)
async def test_a_429_or_503_still_retries_and_sets_no_hold(
    path, kind, url, status, holds, tmp_path
):
    """The operator's decision (2026-12-28): both are temporary, so the pacer escalates and
    the command waits, whichever origin answered."""
    under_test = path(kind, answer=fetch_result(status_code=status, headers={}))

    with pytest.raises(TransientError):
        await under_test.handler(under_test.command("cmd-1", url))

    assert under_test.sent == 1
    assert under_test.pacer.wait_seconds(url) > 1.0
    assert not (tmp_path / "holds").exists()


# --------------------------------------------------------------------------- the worker's wiring


async def test_the_worker_refuses_with_media_off_and_lets_through_after_a_clear(
    monkeypatch, fake_redis, tmp_path
):
    """``run()`` itself: the book it builds from its settings reaches both handlers, and a
    browser fetch's."""
    directory = tmp_path / "wired-holds"
    monkeypatch.setenv("REPLICATOR_READ_BLOCK_MS", "50")
    monkeypatch.setenv("REPLICATOR_BLOB_DIR", str(tmp_path / "blobs"))
    monkeypatch.setenv("REPLICATOR_CAPTURE_ENABLED", "true")
    monkeypatch.setenv("REPLICATOR_BROWSER_FETCH_ENABLED", "true")
    monkeypatch.setenv("REPLICATOR_MEDIA_HOLDS_DIR", str(directory))
    # The two paths share one pacer, and this is about the holds.
    monkeypatch.setenv("REPLICATOR_MIN_HOST_INTERVAL_SECONDS", "0")
    get_settings.cache_clear()
    assert not get_settings().media_enabled
    monkeypatch.setattr("redis.asyncio.Redis.from_url", lambda *a, **kw: fake_redis)
    http, renderer = FakeFetcher(), FakeRenderer()

    async def preflight():
        return None

    renderer.preflight = preflight
    monkeypatch.setattr("src.worker.capture_wiring.build_renderer", lambda *a, **kw: renderer)
    monkeypatch.setattr("src.worker.fetch_wiring.AsyncFetchDriver", lambda client: http)

    async def aclose():
        return None

    http.aclose = aclose
    seen: dict[str, list] = {}

    async def stub_run_loop(*, spec, handler, **kwargs):
        make = capture_command if spec is CAPTURE_SPEC else command
        if spec not in (CAPTURE_SPEC, FETCH_SPEC):
            return
        HoldBook(directory).hold("www.youtube.com", status=0, detail="x")
        outcomes = seen.setdefault(spec.label, [])
        try:
            await handler(make("cmd-1", YOUTUBE))
        except CompletedWithoutBlobError as exc:
            outcomes.append(str(exc.reason))
        if spec is FETCH_SPEC:
            with pytest.raises(CompletedWithoutBlobError, match="www.youtube.com is held"):
                await handler(command("cmd-browser", YOUTUBE, render="browser"))
        HoldBook(directory).file_for("www.youtube.com").unlink()
        await handler(make("cmd-2", YOUTUBE))
        outcomes.append("sent")

    async def one_at_a_time(**kwargs):
        async with lock:
            await stub_run_loop(**kwargs)

    lock = asyncio.Lock()
    monkeypatch.setattr("src.worker.main.run_loop", one_at_a_time)

    async with asyncio.timeout(10):
        await run(asyncio.Event())

    assert list(seen.values()) == [["origin_refused", "sent"]] * 2
    assert len(http.urls) == 1 and len(renderer.requests) == 1
