"""``OwnPending`` against a real server (#371): what fakeredis can't say.

fakeredis advances ``times_delivered`` on a history read but keeps the idle clock;
the server resets it (TESTING.md). The idle clock is what ``XAUTOCLAIM`` reads, so
whether a resumed entry is reclaimable mid-run is a property only a live server
holds. The deleted-entry shape (``(id, {})``) is the server's too.
"""

import asyncio

import pytest
from co_core.pure.adapters.bus.streams import dlq_name
from co_core_aio.bus import AsyncBusConsumer

from src.worker.loop import OwnPending
from tests.worker.conftest import make_command

pytestmark = pytest.mark.integration

GROUP = "replicator.itest-own-pending"
ME = "replicator-itest-own-pending-1"


@pytest.fixture
async def consumer(real_redis, scratch_topic):
    consumer = AsyncBusConsumer(real_redis, topic=scratch_topic, group=GROUP, consumer=ME)
    await consumer.ensure_group(start_id="0")
    return consumer


async def _pend(real_redis, topic, *command_ids):
    ids = [await real_redis.xadd(topic, make_command(command_id=cid)) for cid in command_ids]
    await real_redis.xreadgroup(GROUP, ME, {topic: ">"}, count=len(ids))
    return [entry_id.decode() for entry_id in ids]


async def test_a_history_read_is_a_delivery_and_resets_the_idle_clock(
    real_redis, scratch_topic, consumer
):
    (entry,) = await _pend(real_redis, scratch_topic, "cmd-abandoned")
    await asyncio.sleep(0.3)
    own = OwnPending(client=real_redis, topic=scratch_topic, group=GROUP, consumer=ME)

    got = await own.take(consumer)

    assert [m.payload.command_id for m in got] == ["cmd-abandoned"]
    (pending,) = await real_redis.xpending_range(
        scratch_topic, GROUP, min=entry, max=entry, count=1
    )
    assert pending["times_delivered"] == 2
    assert pending["time_since_delivered"] < 300
    assert await own.take(consumer) is None  # the cursor is past it


async def test_a_trimmed_entry_reads_back_empty_and_is_dead_lettered(
    real_redis, scratch_topic, consumer
):
    gone, kept = await _pend(real_redis, scratch_topic, "cmd-trimmed", "cmd-kept")
    await real_redis.xdel(scratch_topic, gone)
    own = OwnPending(client=real_redis, topic=scratch_topic, group=GROUP, consumer=ME)

    first = await own.take(consumer)
    second = await own.take(consumer)

    assert first == []
    assert [m.message_id for m in second] == [kept]
    assert await real_redis.xlen(dlq_name(scratch_topic)) == 1
    pending = await real_redis.xpending_range(scratch_topic, GROUP, min="-", max="+", count=10)
    assert [p["message_id"].decode() for p in pending] == [kept]


async def test_each_of_n_consumers_walks_only_its_own_history(real_redis, scratch_topic, consumer):
    """#370: N media loops, one group; each boot pass resumes its own, none twice."""
    other = "replicator-itest-own-pending-2"
    mine = await real_redis.xadd(scratch_topic, make_command(command_id="cmd-mine"))
    await real_redis.xreadgroup(GROUP, ME, {scratch_topic: ">"}, count=1)
    theirs = await real_redis.xadd(scratch_topic, make_command(command_id="cmd-theirs"))
    await real_redis.xreadgroup(GROUP, other, {scratch_topic: ">"}, count=1)
    passes = {
        name: OwnPending(client=real_redis, topic=scratch_topic, group=GROUP, consumer=name)
        for name in (ME, other)
    }

    taken = {name: await own.take(consumer) for name, own in passes.items()}

    assert [m.message_id for m in taken[ME]] == [mine.decode()]
    assert [m.message_id for m in taken[other]] == [theirs.decode()]
    assert [await own.take(consumer) for own in passes.values()] == [None, None]
    pending = await real_redis.xpending_range(scratch_topic, GROUP, min="-", max="+", count=10)
    assert {p["message_id"].decode(): p["consumer"].decode() for p in pending} == {
        mine.decode(): ME,
        theirs.decode(): other,
    }
