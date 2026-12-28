"""Replicate's wiring (#29, #189, #399): its consumer, always on, and its loop."""

import asyncio

from src.core.config import get_settings
from src.storage.sweeper import BlobUsage
from src.worker.aliases import AliasTable
from src.worker.holds import HoldBook
from src.worker.loop import REPLICATE_SPEC
from src.worker.pacing import HostPacer
from src.worker.replicate_wiring import build_replicate, replicate_consumer
from src.worker.wiring import Shared

TOPIC = "replicator.test.replicate"


def _shared(settings, fake_redis, *, store=None, permanent=(), aliases=None) -> Shared:
    return Shared(
        settings=settings,
        client=fake_redis,
        stop=asyncio.Event(),
        pacer=HostPacer(settings.min_host_interval_seconds),
        holds=HoldBook(settings.media_holds_dir),
        aliases=AliasTable(bindings={}) if aliases is None else aliases,
        store=object() if store is None else store,
        permanent_stores=permanent,
        usage=BlobUsage(),
        ceiling_bytes=None,
    )


async def test_the_consumer_reads_the_replicate_group(fake_redis):
    """Always on: with no alias provisioned every command is refused with a real
    fact (contract T5), which is what an issuer builds against."""
    consumer = replicate_consumer(fake_redis, get_settings(), topic=TOPIC)
    await consumer.ensure_group(start_id="$")

    (group,) = await fake_redis.xinfo_groups(TOPIC)
    assert group["name"] in (b"replicator.replicate", "replicator.replicate")


def test_the_loop_reads_every_store_and_refuses_the_captures(monkeypatch, fake_redis):
    """Captures are not published (archiver#411): refused by name, not by being
    absent from the sources (#189)."""
    settings = get_settings()
    store, permanent, refused, writers = object(), (object(),), (object(),), {"a": object()}
    aliases = AliasTable(bindings={})
    shared = _shared(settings, fake_redis, store=store, permanent=permanent, aliases=aliases)
    consumer = replicate_consumer(fake_redis, settings, topic=TOPIC)
    seen = {}

    def handler(**kwargs):
        seen.update(kwargs)
        return "the handler"

    monkeypatch.setattr("src.worker.replicate_wiring.build_replicate_handler", handler)

    spec = build_replicate(consumer, shared, refused=refused, writers=writers)

    (loop,) = spec.loops
    assert (loop.consumer, loop.group, loop.spec) == (
        consumer,
        "replicator.replicate",
        REPLICATE_SPEC,
    )
    assert loop.handler == "the handler"
    assert loop.settings is settings
    assert seen["store"] is store
    assert seen["permanent_stores"] is permanent
    assert seen["refused_stores"] is refused
    assert seen["aliases"] is aliases
    assert seen["writers"] is writers
    assert seen["write_timeout_seconds"] == settings.replicate_write_timeout_seconds
    assert spec.ready == {
        "replicate_group": "replicator.replicate",
        "replicate_consumer": "replicator-replicate-1",
    }
