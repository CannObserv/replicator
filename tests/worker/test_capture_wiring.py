"""Capture's wiring (#138, #63, #399): the browser it shares with a browser fetch, and its loop.

``prepare_browser`` launches the one renderer once, when either user wants it, and
says on the ``worker ready`` line what each user got. ``build_capture`` builds the
loop only when the group is on *and* the browser started; the group's names are on
the line either way, since the group exists either way.
"""

import asyncio
from pathlib import Path

import src.worker.capture_wiring
from src.core.config import get_settings
from src.storage.sweeper import BlobUsage
from src.worker.aliases import AliasTable
from src.worker.browser_fetch import BrowserFetcher
from src.worker.capture_wiring import Browser, build_capture, capture_consumer, prepare_browser
from src.worker.holds import HoldBook
from src.worker.loop import CAPTURE_SPEC
from src.worker.pacing import HostPacer
from src.worker.wiring import Shared

TOPIC = "replicator.test.capture"


class FakeRenderer:
    def __init__(self, error: BaseException | None = None) -> None:
        self.error = error
        self.preflights = 0

    async def preflight(self) -> None:
        self.preflights += 1
        if self.error is not None:
            raise self.error


def _renderer(monkeypatch, renderer) -> list:
    built: list = []

    def build(settings, guard):
        built.append(guard)
        return renderer

    monkeypatch.setattr("src.worker.capture_wiring.build_renderer", build)
    return built


def _shared(settings, fake_redis) -> Shared:
    return Shared(
        settings=settings,
        client=fake_redis,
        stop=asyncio.Event(),
        pacer=HostPacer(settings.min_host_interval_seconds),
        holds=HoldBook(settings.media_holds_dir),
        aliases=AliasTable(bindings={}),
        store=object(),
        permanent_stores=(),
        usage=BlobUsage(),
        ceiling_bytes=1234,
    )


# The consumer.


def test_off_there_is_no_capture_consumer(monkeypatch, fake_redis):
    monkeypatch.delenv("REPLICATOR_CAPTURE_ENABLED", raising=False)
    get_settings.cache_clear()

    assert capture_consumer(fake_redis, get_settings(), topic=TOPIC) is None


async def test_on_the_consumer_reads_the_capture_group(monkeypatch, fake_redis):
    monkeypatch.setenv("REPLICATOR_CAPTURE_ENABLED", "true")
    get_settings.cache_clear()

    consumer = capture_consumer(fake_redis, get_settings(), topic=TOPIC)
    await consumer.ensure_group(start_id="0")

    (group,) = await fake_redis.xinfo_groups(TOPIC)
    assert group["name"] in (b"replicator.capture", "replicator.capture")


# The browser.


async def test_with_no_user_the_browser_is_never_built(monkeypatch):
    monkeypatch.delenv("REPLICATOR_BROWSER_FETCH_ENABLED", raising=False)
    get_settings.cache_clear()
    built = _renderer(monkeypatch, FakeRenderer())

    browser = await prepare_browser(get_settings(), capture=False)

    assert built == []
    assert browser == Browser(
        renderer=None, fetcher=None, ready={"capture": "disabled", "browser_fetch": "disabled"}
    )


async def test_browser_fetch_alone_gets_a_fetcher_over_the_one_renderer(monkeypatch):
    monkeypatch.setenv("REPLICATOR_BROWSER_FETCH_ENABLED", "true")
    get_settings.cache_clear()
    renderer = FakeRenderer()
    _renderer(monkeypatch, renderer)

    browser = await prepare_browser(get_settings(), capture=False)

    assert renderer.preflights == 1
    assert browser.renderer is renderer
    assert isinstance(browser.fetcher, BrowserFetcher)
    assert browser.fetcher._loader is renderer
    assert browser.ready == {"capture": "disabled", "browser_fetch": "enabled"}


async def test_a_browser_that_cannot_start_leaves_both_users_unavailable(monkeypatch):
    monkeypatch.setenv("REPLICATOR_BROWSER_FETCH_ENABLED", "true")
    get_settings.cache_clear()
    _renderer(monkeypatch, FakeRenderer(OSError("no launch")))

    browser = await prepare_browser(get_settings(), capture=True)

    assert (browser.renderer, browser.fetcher) == (None, None)
    assert browser.ready == {"capture": "unavailable", "browser_fetch": "unavailable"}


# The loop.


def test_with_no_consumer_there_is_no_capture_spec(fake_redis):
    browser = Browser(renderer=FakeRenderer(), fetcher=None, ready={})

    spec = build_capture(None, browser, _shared(get_settings(), fake_redis), store=object)

    assert spec is None


def test_without_a_browser_the_group_is_named_and_nothing_consumes_it(monkeypatch, fake_redis):
    monkeypatch.setenv("REPLICATOR_CAPTURE_ENABLED", "true")
    get_settings.cache_clear()
    settings = get_settings()
    consumer = capture_consumer(fake_redis, settings, topic=TOPIC)
    browser = Browser(renderer=None, fetcher=None, ready={})

    spec = build_capture(consumer, browser, _shared(settings, fake_redis), store=object)

    assert spec.loops == ()
    assert spec.ready == {
        "capture_group": "replicator.capture",
        "capture_consumer": "replicator-capture-1",
    }


def test_the_loop_renders_into_its_own_store_on_fetch_s_pacer_and_disk(monkeypatch, fake_redis):
    """Fetch's pacer, usage and ceiling: a capture is an origin request on the same disk.
    Its own store (#189): never the raw one."""
    monkeypatch.setenv("REPLICATOR_CAPTURE_ENABLED", "true")
    get_settings.cache_clear()
    settings = get_settings()
    shared = _shared(settings, fake_redis)
    consumer = capture_consumer(fake_redis, settings, topic=TOPIC)
    renderer, store = FakeRenderer(), object()
    seen = {}

    def handler(**kwargs):
        seen.update(kwargs)
        return "the handler"

    monkeypatch.setattr("src.worker.capture_wiring.build_capture_handler", handler)

    spec = build_capture(
        consumer, Browser(renderer=renderer, fetcher=None, ready={}), shared, store=lambda: store
    )

    (loop,) = spec.loops
    assert (loop.consumer, loop.group, loop.spec) == (consumer, "replicator.capture", CAPTURE_SPEC)
    assert loop.handler == "the handler"
    assert loop.settings is settings
    assert loop.own_pending is None
    assert seen["renderer"] is renderer
    assert seen["store"] is store
    assert seen["pacer"] is shared.pacer
    assert seen["usage"] is shared.usage
    assert seen["ceiling_bytes"] == 1234
    assert seen["stop"] is shared.stop


# The pieces, each on its own.


def test_the_capture_runbook_is_a_file_in_the_repo():
    """The cgroup's and every launch error's pointer (#240): a moved runbook would
    leave the CRITICAL naming nothing, with every assertion above still green."""
    repo = Path(__file__).resolve().parents[2]

    assert (repo / src.worker.capture_wiring.CAPTURE_RUNBOOK).is_file()


def test_the_renderer_is_built_against_the_settings_cgroup_and_path(monkeypatch, tmp_path):
    monkeypatch.setenv("REPLICATOR_CAPTURE_CGROUP", "off")
    monkeypatch.setenv("REPLICATOR_PLAYWRIGHT_BROWSERS_PATH", str(tmp_path / "pw"))
    get_settings.cache_clear()
    guard = object()

    renderer = src.worker.capture_wiring.build_renderer(get_settings(), guard)

    assert renderer._runtime.browsers_path == tmp_path / "pw"
    assert renderer._runtime.cgroup is None
    assert renderer._guard is guard


def test_with_the_cgroup_on_the_renderer_prepares_it_at_the_settings_cap(monkeypatch):
    prepared: dict = {}

    def prepare(**kwargs):
        prepared.update(kwargs)
        return "the cgroup"

    monkeypatch.setattr("src.worker.capture_wiring.BrowserCgroup.prepare", prepare)
    get_settings.cache_clear()

    renderer = src.worker.capture_wiring.build_renderer(get_settings(), object())

    assert prepared == {"memory_max": 1536 * 1024 * 1024}
    assert renderer._runtime.cgroup == "the cgroup"
