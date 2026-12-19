"""The boot pass over this consumer's own pending entries (#371, Finding 1).

A media command a stop abandoned stays pending on this consumer, and the reclaim
would not hand it back for ``REPLICATOR_MEDIA_CLAIM_MIN_IDLE_MS`` (4 h 10 m). Its
kept scratch would sit on disk that long while ``>`` hands out new commands. So the
media loop, once at boot, reads its own history (``XREADGROUP … <id>``) before
anything else: each entry once, the cursor past it, until the history runs dry.

Measured on valkey 7.2.14: a history read advances ``times_delivered`` and resets
the idle clock, as a reclaim does. fakeredis advances the counter but keeps the
idle clock (TESTING.md).
"""

import asyncio

from co_core.pure.adapters.bus.streams import dlq_name
from co_core.pure.models.changes import ContentFetchCommand

from src.core.errors import TransientError
from src.worker.loop import FETCH_SPEC, Outcome, OwnPending, PollCadence, poll_once, run_loop
from tests.worker.conftest import (
    GROUP,
    TOPIC,
    collected_reports,
    make_command,
    process_one,
)

ME = "replicator@test"


def _own(fake_redis) -> OwnPending:
    return OwnPending(client=fake_redis, topic=TOPIC, group=GROUP, consumer=ME)


async def _pend_on(fake_redis, consumer_name: str, *command_ids: str) -> list[str]:
    """Deliver each command to ``consumer_name`` and leave it pending."""
    ids = [await fake_redis.xadd(TOPIC, make_command(command_id=cid)) for cid in command_ids]
    await fake_redis.xreadgroup(GROUP, consumer_name, {TOPIC: ">"}, count=len(ids))
    return [entry_id.decode() for entry_id in ids]


def _ids(messages) -> list[str]:
    return [message.payload.command_id for message in messages]


async def test_a_restart_resumes_its_own_pending_entry_before_reading_new_ones(
    fake_redis, consumer, settings
):
    await _pend_on(fake_redis, ME, "cmd-abandoned")
    await fake_redis.xadd(TOPIC, make_command(command_id="cmd-new"))
    cadence = PollCadence(own_pending=_own(fake_redis))

    first = await poll_once(fake_redis, consumer, settings, group=GROUP, cadence=cadence)
    await process_one(fake_redis, consumer, settings, first[0], _noop)
    second = await poll_once(fake_redis, consumer, settings, group=GROUP, cadence=cadence)

    assert _ids(first) == ["cmd-abandoned"]
    assert _ids(second) == ["cmd-new"]
    assert cadence.own_pending is None  # the pass ran once, and is over


async def test_the_pass_moves_past_an_entry_that_stays_pending(fake_redis, consumer, settings):
    """Re-reading ``0`` would hand back a transient failure every poll: #98's starvation."""
    await _pend_on(fake_redis, ME, "cmd-still-failing", "cmd-second")
    cadence = PollCadence(own_pending=_own(fake_redis))

    async def transient(command: ContentFetchCommand) -> None:
        raise TransientError("still down")

    first = await poll_once(fake_redis, consumer, settings, group=GROUP, cadence=cadence)
    assert await process_one(fake_redis, consumer, settings, first[0], transient) is Outcome.RETRY
    second = await poll_once(fake_redis, consumer, settings, group=GROUP, cadence=cadence)
    third = await poll_once(fake_redis, consumer, settings, group=GROUP, cadence=cadence)

    assert _ids(first) == ["cmd-still-failing"]
    assert _ids(second) == ["cmd-second"]
    assert third == []


async def test_another_consumers_pending_entries_are_left_to_the_reclaim(
    fake_redis, consumer, settings
):
    await _pend_on(fake_redis, "replicator@dead-worker", "cmd-theirs")
    cadence = PollCadence(own_pending=_own(fake_redis))

    got = await poll_once(fake_redis, consumer, settings, group=GROUP, cadence=cadence)

    assert got == []
    pending = await fake_redis.xpending_range(TOPIC, GROUP, min="-", max="+", count=10)
    assert [p["consumer"] for p in pending] == [b"replicator@dead-worker"]


async def test_a_trimmed_pending_entry_is_dead_lettered_and_the_pass_continues(
    fake_redis, consumer, settings
):
    """A deleted entry reads back as ``(id, {})``: the anomaly route, as ``_read``'s."""
    gone, kept = await _pend_on(fake_redis, ME, "cmd-trimmed", "cmd-kept")
    await fake_redis.xdel(TOPIC, gone)
    cadence = PollCadence(own_pending=_own(fake_redis))

    first = await poll_once(fake_redis, consumer, settings, group=GROUP, cadence=cadence)
    second = await poll_once(fake_redis, consumer, settings, group=GROUP, cadence=cadence)

    assert first == []
    assert _ids(second) == ["cmd-kept"]
    assert await fake_redis.xlen(dlq_name(TOPIC)) == 1
    pending = await fake_redis.xpending_range(TOPIC, GROUP, min="-", max="+", count=10)
    assert [p["message_id"].decode() for p in pending] == [kept]


async def test_a_history_read_is_counted_as_a_delivery(fake_redis, consumer, settings):
    """What the broker does (valkey 7.2.14), and so what the delivery ceiling sees."""
    (entry,) = await _pend_on(fake_redis, ME, "cmd-abandoned")
    cadence = PollCadence(own_pending=_own(fake_redis))

    await poll_once(fake_redis, consumer, settings, group=GROUP, cadence=cadence)

    (pending,) = await fake_redis.xpending_range(TOPIC, GROUP, min=entry, max=entry, count=1)
    assert pending["times_delivered"] == 2


async def test_without_the_pass_an_abandoned_entry_waits_for_the_reclaim(
    fake_redis, consumer, settings
):
    """Every loop but media's: ``claim_stale``'s role is unchanged."""
    await _pend_on(fake_redis, ME, "cmd-abandoned")

    got = await poll_once(fake_redis, consumer, settings, group=GROUP, cadence=PollCadence())

    assert got == []


async def test_run_loop_takes_the_pass_first_when_given_one(fake_redis, consumer, settings):
    await _pend_on(fake_redis, ME, "cmd-abandoned")
    await fake_redis.xadd(TOPIC, make_command(command_id="cmd-new"))
    stop = asyncio.Event()
    seen: list[str] = []

    async def handler(command: ContentFetchCommand) -> None:
        seen.append(command.command_id)
        if len(seen) == 2:
            stop.set()

    async with asyncio.timeout(5):
        await run_loop(
            client=fake_redis,
            consumer=consumer,
            group=GROUP,
            settings=settings,
            handler=handler,
            reporter=collected_reports(),
            spec=FETCH_SPEC,
            stop=stop,
            own_pending=_own(fake_redis),
        )

    assert seen == ["cmd-abandoned", "cmd-new"]


async def _noop(command: ContentFetchCommand) -> None:
    return None
