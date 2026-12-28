"""Persist's wiring (#114, #189, #399): its consumer, off unless turned on, and its loop."""

import asyncio

from src.core.config import get_settings
from src.storage.sweeper import BlobUsage
from src.worker.aliases import AliasTable
from src.worker.holds import HoldBook
from src.worker.loop import PERSIST_SPEC
from src.worker.pacing import HostPacer
from src.worker.persist_wiring import PERSIST_DISABLED, build_persist, persist_consumer
from src.worker.wiring import Shared

TOPIC = "replicator.test.persist"


def _shared(settings, fake_redis, *, store, permanent) -> Shared:
    return Shared(
        settings=settings,
        client=fake_redis,
        stop=asyncio.Event(),
        pacer=HostPacer(settings.min_host_interval_seconds),
        holds=HoldBook(settings.media_holds_dir),
        aliases=AliasTable(bindings={}),
        store=store,
        permanent_stores=(permanent,),
        usage=BlobUsage(),
        ceiling_bytes=None,
    )


def _on(monkeypatch):
    monkeypatch.setenv("REPLICATOR_PERSIST_ENABLED", "true")
    monkeypatch.setenv("REPLICATOR_PERMANENT_BUCKET", "a-permanent-bucket")
    get_settings.cache_clear()
    return get_settings()


def test_off_there_is_no_persist_consumer_and_the_line_says_disabled(monkeypatch, fake_redis):
    """No consumer, no group: a broker that has not granted the stream refuses
    ``XGROUP CREATE``, the one refusal that does not retry (broker#64)."""
    monkeypatch.delenv("REPLICATOR_PERSIST_ENABLED", raising=False)
    get_settings.cache_clear()

    assert persist_consumer(fake_redis, get_settings(), topic=TOPIC) is None
    assert PERSIST_DISABLED == {"persist": "disabled"}


async def test_on_the_consumer_reads_the_persist_group(monkeypatch, fake_redis):
    consumer = persist_consumer(fake_redis, _on(monkeypatch), topic=TOPIC)
    await consumer.ensure_group(start_id="$")

    (group,) = await fake_redis.xinfo_groups(TOPIC)
    assert group["name"] in (b"replicator.persist", "replicator.persist")


def test_with_no_consumer_there_is_no_persist_spec(fake_redis):
    shared = _shared(get_settings(), fake_redis, store=object(), permanent=object())

    assert build_persist(None, shared, captures=None) is None


def test_the_loop_keeps_from_the_temp_store_into_the_first_permanent_one(monkeypatch, fake_redis):
    """A capture is kept with captures, never in the raw permanent store (#189)."""
    settings = _on(monkeypatch)
    store, permanent, captures = object(), object(), object()
    shared = _shared(settings, fake_redis, store=store, permanent=permanent)
    consumer = persist_consumer(fake_redis, settings, topic=TOPIC)
    seen = {}

    def handler(**kwargs):
        seen.update(kwargs)
        return "the handler"

    monkeypatch.setattr("src.worker.persist_wiring.build_persist_handler", handler)

    spec = build_persist(consumer, shared, captures=captures)

    (loop,) = spec.loops
    assert (loop.consumer, loop.group, loop.spec) == (consumer, "replicator.persist", PERSIST_SPEC)
    assert loop.handler == "the handler"
    assert loop.settings is settings
    assert (seen["store"], seen["permanent"], seen["captures"]) == (store, permanent, captures)
    assert spec.ready == {
        "persist": "enabled",
        "persist_group": "replicator.persist",
        "persist_consumer": "replicator-persist-1",
    }
