"""Each command group's consumer and the name it registers under (#77, #399).

Assertions read the broker's own view (``xinfo_*``) rather than the consumer's
attributes — co-core keeps those private, and the observable Redis state is the
contract that matters for competing consumers and crash recovery.
"""

from co_core.pure.adapters.bus import streams

from src.core.config import get_settings
from src.worker.consumers import build_consumer, consumer_name_for, resolve_consumer_name
from tests.worker.conftest import make_command


async def test_ensure_group_targets_the_command_stream(fake_redis):
    consumer = build_consumer(fake_redis, get_settings())
    await consumer.ensure_group(start_id="$")

    assert streams.CONTENT_FETCH == "content.fetch"
    assert await fake_redis.exists(streams.CONTENT_FETCH)


async def test_the_command_stream_is_overridable(fake_redis):
    """A live-broker test must be able to consume from a scratch stream.

    ``content.fetch`` is the live command stream ``replicator.service`` is
    polling: a frame an integration run added there would be fetched for real.
    The default stays production's, so only a caller that asks can move.
    """
    topic = "replicator.itest.fetch"

    consumer = build_consumer(fake_redis, get_settings(), topic=topic)
    await consumer.ensure_group(start_id="$")

    assert await fake_redis.exists(topic)
    assert not await fake_redis.exists(streams.CONTENT_FETCH)


async def test_consumer_registers_under_the_configured_group(fake_redis, monkeypatch):
    """The configured name is the identity Redis records — asserted on delivery.

    A *delivered* message registers a consumer on every engine. An empty poll
    did not on Redis 7.0 (GH #3) and does on the broker's Valkey 7.2 (#251), so
    triggering it with real bytes keeps this assertion true of either. The
    empty-poll half lives in ``tests/worker/test_main_integration.py``.
    """
    monkeypatch.setenv("REPLICATOR_CONSUMER_GROUP", "replicator.fetch")
    monkeypatch.setenv("REPLICATOR_CONSUMER_NAME", "replicator@test")

    consumer = build_consumer(fake_redis, get_settings())
    await consumer.ensure_group(start_id="$")
    await fake_redis.xadd(streams.CONTENT_FETCH, make_command())
    await consumer.read(count=1, block_ms=1)

    groups = await fake_redis.xinfo_groups(streams.CONTENT_FETCH)
    assert [g["name"] for g in groups] == [b"replicator.fetch"]

    consumers = await fake_redis.xinfo_consumers(streams.CONTENT_FETCH, "replicator.fetch")
    assert [c["name"] for c in consumers] == [b"replicator@test"]


def test_consumer_name_is_derived_from_the_group():
    """``replicator.fetch`` -> ``replicator-fetch-1`` (#77, archiver#156).

    Derived from the group rather than written per caller, so the next group
    consumer inherits the convention instead of copying a literal — and stable
    across restarts *and* VM moves, which is the whole point: a restart reuses
    its registration, so the orphan leak cannot recur and needs no periodic
    sweep and no shutdown hook that a ``SIGKILL`` would skip anyway.
    """
    assert resolve_consumer_name("replicator.fetch") == "replicator-fetch-1"
    assert resolve_consumer_name("replicator.replicate") == "replicator-replicate-1"


def test_one_precedence_rule_serves_every_caller(monkeypatch):
    """``consumer_name_for`` is the single site where an override beats the default.

    It was written out three times — in ``build_consumer`` and once per journal
    name — and the copies agreed only because their ``group`` arguments were kept
    in step by hand. A journal line naming a consumer the broker never registered
    sends an operator to ``XINFO`` after something that does not exist (CR round 1).
    """
    monkeypatch.delenv("REPLICATOR_CONSUMER_NAME", raising=False)
    monkeypatch.delenv("REPLICATOR_REPLICATE_CONSUMER_NAME", raising=False)
    settings = get_settings()

    assert consumer_name_for(settings, settings.consumer_group) == "replicator-fetch-1"
    assert (
        consumer_name_for(settings, settings.replicate_consumer_group) == "replicator-replicate-1"
    )
    assert consumer_name_for(settings, settings.persist_consumer_group) == "replicator-persist-1"


def test_the_persist_override_moves_only_its_own_group(monkeypatch):
    monkeypatch.setenv("REPLICATOR_PERSIST_CONSUMER_NAME", "replicator-persist-dev")
    monkeypatch.delenv("REPLICATOR_CONSUMER_NAME", raising=False)
    monkeypatch.delenv("REPLICATOR_REPLICATE_CONSUMER_NAME", raising=False)
    settings = get_settings()

    assert consumer_name_for(settings, settings.persist_consumer_group) == "replicator-persist-dev"
    assert consumer_name_for(settings, settings.consumer_group) == "replicator-fetch-1"


def test_an_override_moves_only_its_own_group(monkeypatch):
    """Overriding the fetch name must not rename the replicate consumer.

    The dev-worker invocation the docs *require* while the service runs sets the
    fetch override; when that also renamed the replicate consumer, the registration
    in ``replicator.replicate`` read ``replicator-fetch-…`` (CR round 1).
    """
    monkeypatch.setenv("REPLICATOR_CONSUMER_NAME", "replicator-fetch-greg-dev")
    monkeypatch.delenv("REPLICATOR_REPLICATE_CONSUMER_NAME", raising=False)
    settings = get_settings()

    assert consumer_name_for(settings, settings.consumer_group) == "replicator-fetch-greg-dev"
    assert (
        consumer_name_for(settings, settings.replicate_consumer_group) == "replicator-replicate-1"
    )


async def test_the_override_reaches_the_registration_it_names(fake_redis, monkeypatch):
    """End to end at the broker: each override lands in its own group, and only it."""
    monkeypatch.setenv("REPLICATOR_CONSUMER_NAME", "replicator-fetch-9")
    monkeypatch.setenv("REPLICATOR_REPLICATE_CONSUMER_NAME", "replicator-replicate-9")
    settings = get_settings()

    fetch = build_consumer(fake_redis, settings)
    replicate = build_consumer(
        fake_redis,
        settings,
        topic=streams.CONTENT_REPLICATE,
        group=settings.replicate_consumer_group,
    )
    for reader in (fetch, replicate):
        await reader.ensure_group(start_id="$")
        await reader.read(count=1, block_ms=1)

    registered = {
        topic: [c["name"] for c in await fake_redis.xinfo_consumers(topic, group)]
        for topic, group in (
            (streams.CONTENT_FETCH, settings.consumer_group),
            (streams.CONTENT_REPLICATE, settings.replicate_consumer_group),
        )
    }
    assert registered == {
        streams.CONTENT_FETCH: [b"replicator-fetch-9"],
        streams.CONTENT_REPLICATE: [b"replicator-replicate-9"],
    }


async def test_each_group_registers_under_its_own_derived_name(fake_redis, monkeypatch):
    """Two command streams, two groups, two names — with nothing configured.

    The bug this closes is that both loops took a single process-wide
    ``REPLICATOR_CONSUMER_NAME``, so the derivation has to be per-group or the
    two registrations collapse back onto one string.

    fakeredis registers a consumer on an empty poll, as the broker's Valkey 7.2
    does and Redis 7.0 did not (GH #3, #251). That is relied on here
    deliberately, so the assertion is about the name ``build_consumer`` passed
    and not about decoding a payload for each of two different command schemas.
    """
    monkeypatch.delenv("REPLICATOR_CONSUMER_NAME", raising=False)
    get_settings.cache_clear()
    settings = get_settings()

    fetch = build_consumer(fake_redis, settings)
    replicate = build_consumer(
        fake_redis,
        settings,
        topic=streams.CONTENT_REPLICATE,
        group=settings.replicate_consumer_group,
    )
    for reader in (fetch, replicate):
        await reader.ensure_group(start_id="$")
        await reader.read(count=1, block_ms=1)

    registered = {
        topic: [c["name"] for c in await fake_redis.xinfo_consumers(topic, group)]
        for topic, group in (
            (streams.CONTENT_FETCH, settings.consumer_group),
            (streams.CONTENT_REPLICATE, settings.replicate_consumer_group),
        )
    }
    assert registered == {
        streams.CONTENT_FETCH: [b"replicator-fetch-1"],
        streams.CONTENT_REPLICATE: [b"replicator-replicate-1"],
    }


async def test_ensure_group_is_idempotent(fake_redis):
    """A pre-existing group must not raise — every restart re-runs ensure_group."""
    consumer = build_consumer(fake_redis, get_settings())
    await consumer.ensure_group(start_id="$")
    await consumer.ensure_group(start_id="$")

    groups = await fake_redis.xinfo_groups(streams.CONTENT_FETCH)
    assert [g["name"] for g in groups] == [b"replicator.fetch"]


def test_the_capture_override_moves_only_its_own_group(monkeypatch):
    monkeypatch.setenv("REPLICATOR_CAPTURE_CONSUMER_NAME", "replicator-capture-dev")
    get_settings.cache_clear()
    settings = get_settings()

    assert consumer_name_for(settings, settings.capture_consumer_group) == "replicator-capture-dev"
    # Every other group, the default branch included (CR 35): a leak into the default
    # would register fetch's consumer under capture's name.
    for group in (
        settings.consumer_group,
        settings.replicate_consumer_group,
        settings.persist_consumer_group,
    ):
        assert consumer_name_for(settings, group) != "replicator-capture-dev"
