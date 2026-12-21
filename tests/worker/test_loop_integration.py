"""The consume path against the real broker — what fakeredis cannot settle.

The fake is sound for consumer-group *mechanics*, and the default suite leans on
it for every outcome ``process_message`` can produce. It is no witness to
*timing*: below 2.41.0 it ignored ``block`` on an ``XREADGROUP`` with ``COUNT``
(#262), and its clock is no evidence of the broker's. On Redis 7.0 it diverged
on *lifecycle* too, registering a consumer on an empty ``XREADGROUP``, which the
broker's Valkey 7.2 also does (GH #3, #251, covered in
``test_main_integration.py``). So the properties here are the ones whose truth is
a claim about *when* Redis acts, or about a reply shape the fake never produces:

1. ``claim_stale_page`` against a real PEL — the reason there is a Redis floor.
   ``XAUTOCLAIM``'s three-element reply, with the deleted-ids element added in
   7.0, is unpacked inside co-core; below that floor this raises. No test had
   ever run it against a server that implements it.
2. The blocking read. ``REPLICATOR_READ_BLOCK_MS`` bounds worst-case shutdown
   latency and the unit's ``TimeoutStopSec`` is sized against it — a relationship
   asserted only by arithmetic in a comment until now.
3. ``times_delivered`` on a reclaim. The delivery ceiling is a bound in *time*
   rather than in retries precisely because the counter advances only when a
   message is reclaimed.
4. The DLQ round-trip, including the ``XRANGE``-by-id re-read for a frame that
   failed to decode and the provenance-only entry when that entry is gone.
5. Fact-before-ack on a permanent failure (#9). ``dead_letter`` acks inside
   itself, so "the ``fetch_failed`` is on the stream by the time the PEL is
   empty" is an ordering claim about the broker's own state, not about a
   sequence of calls a spy could record.
6. A handler slower than the idle window (#98). ``XAUTOCLAIM`` restarts an
   entry's idle clock when it *claims* it, so a slow transient failure hands back
   an entry that is reclaimable the moment it is released. The fake settles the
   turn order with the window at zero; this runs it at the ratio the issue
   reproduced, against the clock that makes the ratio matter.
7. Several slow failing entries (#102). The same restarted idle clock, on the
   PEL's side of the turn: from ``0-0`` the oldest reclaimable entry wins every
   recovery turn, so recovery walks the list instead. Run at #98's ratio.
8. ``XAUTOCLAIM``'s attempt budget (#109). One call inspects ``count * 10``
   pending entries, a limit fakeredis does not have of its own, so a reclaimable
   entry behind more young ones than that is reached only by following the
   cursor across pages.

Everything runs on ``replicator.itest.*`` scratch streams. The ``real_redis``
fixture refuses db 0 outright — the database that carries the live
``content.fetch`` the running service consumes — and any non-loopback host (#132),
but those guards are the backstop, not the plan.
"""

import asyncio
import time
import uuid
from collections.abc import AsyncGenerator
from types import MappingProxyType

import httpx
import pytest
from co_core.pure.adapters.bus.exceptions import BusMessageAnomaly
from co_core.pure.adapters.bus.streams import dlq_name
from co_core.pure.models.changes import FetchFailedEvent
from co_core.pure.util.hashing import sha256
from co_core_aio.fetch import AsyncFetchDriver
from co_core_sync.drivers.blobstore import LocalBlobStore
from pydantic import SecretStr

from scripts.seed_fetch import last_id, publish, resolve_blobs_topic, watch_for_facts
from src.core.config import get_settings
from src.core.errors import TransientError
from src.worker.consumers import build_consumer
from src.worker.credentials import FetchCredential, FetchCredentialTable
from src.worker.egress import CommandScopeTransport, never_storing_cookies
from src.worker.handler import build_handler
from src.worker.loop import (
    DEDUPE_KEY_PREFIX,
    FETCH_SPEC,
    Outcome,
    claim_once,
    dead_letter_anomaly,
    poll_once,
    run_loop,
)
from src.worker.reporter import build_failure_reporter
from tests.worker.conftest import (
    BODY,
    FakeFetcher,
    collected_reports,
    dlq_entries,
    fetch_result,
    make_command,
)

pytestmark = pytest.mark.integration

GROUP = "replicator.itest"
CONSUMER = "replicator@itest"

# Short enough that a reclaim test is not a wall-clock tax, long enough that the
# read preceding it does not fall inside the window by accident. Production runs
# 60s (REPLICATOR_CLAIM_MIN_IDLE_MS); the property under test is unaffected by
# the size of the window, only by its existence.
CLAIM_MIN_IDLE_MS = 100

# The window a read waits when nothing arrives. Deliberately small: the point is
# that it blocks at all, and every assertion below is a lower bound. It also
# bounds how long the end-to-end loop takes to notice its stop event.
READ_BLOCK_MS = 300

# How long the #98 test's slow handler holds the loop before failing: three idle
# windows, so the entry it releases is reclaimable at once by a wide margin — a
# scheduler hiccup only makes it more so. How many attempts it gets before the
# run is called off: past the one reclaim a fixed loop spends before reading.
# And the slack past those attempts before the run counts as hung — generous,
# because the loop exits on its stop event well inside it.
SLOW_HANDLER_SECONDS = 3 * CLAIM_MIN_IDLE_MS / 1000
SLOW_ATTEMPTS_BEFORE_GIVING_UP = 6
SLOW_RUN_MARGIN_SECONDS = 5

# The end-to-end run writes a real replicator:cmd:* dedupe key. Teardown deletes
# it; this is the backstop for a run that dies before teardown, and it is short
# because nothing on the scratch database has any reason to be deduped later.
DEDUPE_TTL_SECONDS = 60

# How long the end-to-end test waits for its fact. Generous against a busy shared
# VM; the loop normally closes in well under a second.
FACT_TIMEOUT_SECONDS = 15


@pytest.fixture
def itest_settings():
    """Production settings with the identity and the timers a scratch run needs.

    ``model_copy`` rather than monkeypatched env, following the recovery tests:
    the override is per-test data, not configuration the worker would ever read.
    """
    return get_settings().model_copy(
        update={
            "consumer_group": GROUP,
            "consumer_name": CONSUMER,
            "claim_min_idle_ms": CLAIM_MIN_IDLE_MS,
            "read_block_ms": READ_BLOCK_MS,
        }
    )


@pytest.fixture
async def itest_consumer(real_redis, scratch_topic, itest_settings):
    """The production wiring, pointed at a scratch stream.

    ``build_consumer`` rather than a bare ``AsyncBusConsumer`` so the topic seam
    the integration suite depends on is itself exercised against a real broker.
    ``start_id="0"`` so a frame added before the group exists is still delivered
    — ordering is a hazard these tests have no reason to carry.
    """
    consumer = build_consumer(real_redis, itest_settings, topic=scratch_topic)
    await consumer.ensure_group(start_id="0")
    return consumer


@pytest.fixture
async def scratch_blobs_topic(real_redis, scratch_topic) -> AsyncGenerator[str]:
    """Where the end-to-end run's facts land, deleted afterwards.

    Derived from ``scratch_topic`` so one uuid identifies the whole run, and kept
    off the real ``content.blobs``: a fact written there would announce a blob
    under ``tmp_path`` that is gone before anything could open it.

    Named by the seed harness's own rule rather than by a second copy of it
    (CR #11) — a test watching a stream the tool would not have chosen proves
    less than it appears to.
    """
    topic = resolve_blobs_topic(scratch_topic, None)
    try:
        yield topic
    finally:
        await real_redis.delete(topic)


@pytest.fixture
async def dedupe_keys(real_redis) -> AsyncGenerator[list[str]]:
    """Collects the ``replicator:cmd:*`` keys a test creates, and deletes them.

    They are the one thing an integration run leaves outside the
    ``replicator.itest.*`` namespace — the prefix is a constant in
    ``src.worker.loop`` — so the session sweeper cannot reach them and the run
    has to clean up after itself.
    """
    keys: list[str] = []
    try:
        yield keys
    finally:
        if keys:
            await real_redis.delete(*keys)


async def times_delivered(client, topic: str, message_id: str) -> int:
    """The broker's own delivery counter for one pending entry."""
    entries = await client.xpending_range(topic, GROUP, min=message_id, max=message_id, count=1)
    return int(entries[0]["times_delivered"])


async def keyspace(client) -> set[str]:
    """Every key on the scratch database, as an operator would see it.

    ``scan_iter``, not ``KEYS``: Redis is single-threaded *across databases*, and
    the server may be one whose db 0 carries a live bus. A blocking scan of the
    scratch db would block that one too. Matches
    ``_expire_leftovers`` in ``tests/conftest.py`` (CR #4).
    """
    return {key.decode() async for key in client.scan_iter(match="*")}


async def seed_and_consume(
    real_redis, scratch_topic, blobs_topic, dedupe_keys, settings, tmp_path, url
):
    """Run one command all the way through the loop; return the facts it produced.

    The wiring is ``run()``'s, minus the process-level concerns ``run()`` owns
    (signals, client lifetime, creating the blob directory): ``ensure_group``,
    then ``run_loop`` over the real handler. The command comes from the seed
    harness and the fact is read back by the harness's own ``--watch`` machinery,
    so a passing run exercises the operator tool as well as the worker.
    """
    consumer = build_consumer(real_redis, settings, topic=scratch_topic)
    await consumer.ensure_group(start_id="0")
    handler = build_handler(
        fetcher=FakeFetcher(),
        store=LocalBlobStore(tmp_path, touch_on_rereference=True),
        client=real_redis,
        settings=settings,
        blobs_topic=blobs_topic,
    )
    stop = asyncio.Event()
    loop = asyncio.create_task(
        run_loop(
            client=real_redis,
            consumer=consumer,
            group=GROUP,
            settings=settings,
            handler=handler,
            # Same scratch stream as the handler's facts, for the same reason: a
            # fetch_failed on the real content.blobs during a test would tell an
            # issuer that a command it is waiting on has failed.
            reporter=build_failure_reporter(client=real_redis, blobs_topic=blobs_topic),
            spec=FETCH_SPEC,
            stop=stop,
        )
    )

    start_id = await last_id(real_redis, blobs_topic)
    (seeded,) = await publish(real_redis, scratch_topic, [url])
    dedupe_keys.append(FETCH_SPEC.dedupe_key(seeded.command_id))
    try:
        return await watch_for_facts(
            real_redis,
            blobs_topic,
            start_id,
            {seeded.command_id},
            timeout_seconds=FACT_TIMEOUT_SECONDS,
        )
    finally:
        # In a finally, and awaited: a watch that timed out must not leave a loop
        # task consuming streams the fixtures are about to delete underneath it.
        stop.set()
        await asyncio.wait_for(loop, timeout=5)


async def test_a_message_left_pending_is_reclaimed(
    real_redis, scratch_topic, itest_consumer, itest_settings
):
    """Crash recovery, against a PEL the broker actually keeps.

    This is the path the Redis floor exists for (>= 7.0; 7.2 since #256): co-core unpacks
    ``XAUTOCLAIM``'s three-element reply, and the third element does not exist
    below 7.0. ``scripts/check_redis_floor.sh`` guards it as an ExecStartPre;
    this is the test that would have caught a floor violation regardless.
    """
    await real_redis.xadd(scratch_topic, make_command("cmd-orphan"))
    (delivered,) = await itest_consumer.read(count=1, block_ms=READ_BLOCK_MS)
    # Deliberately not acked — exactly what a worker killed mid-handler leaves.
    await asyncio.sleep(CLAIM_MIN_IDLE_MS / 1000)

    reclaimed = await claim_once(real_redis, itest_consumer, itest_settings, group=GROUP)

    assert [message.message_id for message in reclaimed] == [delivered.message_id]


async def test_a_reclaimable_entry_past_one_calls_attempt_budget_is_reached(
    real_redis, scratch_topic, itest_consumer, itest_settings
):
    """#109: an empty page with a live cursor is scanned on from, not taken as the end."""
    for n in range(12):
        await real_redis.xadd(scratch_topic, make_command(f"cmd-young-{n}"))
    await real_redis.xadd(scratch_topic, make_command("cmd-stale"))
    delivered = await real_redis.xreadgroup(
        GROUP, "replicator@dead-worker", {scratch_topic: ">"}, count=13
    )
    stale_id = delivered[0][1][-1][0]
    # Age the last entry past the window by the server's own clock, and leave the
    # twelve ahead of it young — more than the ten one ``count=1`` call inspects.
    await real_redis.xclaim(
        scratch_topic, GROUP, "replicator@dead-worker", 0, [stale_id], idle=10 * CLAIM_MIN_IDLE_MS
    )

    reclaimed = await claim_once(real_redis, itest_consumer, itest_settings, group=GROUP)

    assert [message.message_id for message in reclaimed] == [stale_id.decode()]


async def test_a_message_younger_than_the_idle_window_is_left_alone(
    real_redis, scratch_topic, itest_consumer, itest_settings
):
    """The window is what keeps a reclaim from stealing live work.

    Without it, ``claim_once`` running ahead of every read would pull back
    messages another worker is still handling — at-least-once turned into
    duplicate-always.

    The window here is much wider than the rest of the module's, and that is the
    point: this is the one assertion whose *failure* direction is "too much time
    passed". At the module's 100ms a scheduler hiccup between the read and the
    claim would make the entry genuinely reclaimable, and the test would fail for
    reasons that have nothing to do with the code. Fifty times the expected gap
    leaves the property intact and the flakiness behind (CR #1).
    """
    patient = itest_settings.model_copy(update={"claim_min_idle_ms": 5_000})
    await real_redis.xadd(scratch_topic, make_command("cmd-in-flight"))
    await itest_consumer.read(count=1, block_ms=READ_BLOCK_MS)

    assert await claim_once(real_redis, itest_consumer, patient, group=GROUP) == []


async def test_a_reclaim_advances_the_delivery_counter(
    real_redis, scratch_topic, itest_consumer, itest_settings
):
    """XPENDING's counter is the retry accounting — no side counter to reconcile.

    It advances on a reclaim and only on a reclaim, which is what makes
    ``REPLICATOR_MAX_DELIVERY_ATTEMPTS`` a ceiling in time (attempts x
    ``claim_min_idle_ms``) rather than in retries.
    """
    await real_redis.xadd(scratch_topic, make_command("cmd-counted"))
    (delivered,) = await itest_consumer.read(count=1, block_ms=READ_BLOCK_MS)
    assert await times_delivered(real_redis, scratch_topic, delivered.message_id) == 1

    await asyncio.sleep(CLAIM_MIN_IDLE_MS / 1000)
    await claim_once(real_redis, itest_consumer, itest_settings, group=GROUP)

    assert await times_delivered(real_redis, scratch_topic, delivered.message_id) == 2


async def test_a_handler_slower_than_the_idle_window_does_not_stop_the_group_reading(
    real_redis, scratch_topic, dedupe_keys, itest_consumer, itest_settings
):
    """#98's reproduction, as a test: one reclaim between reads, not all of them.

    Before the fix this ran the slow command until the attempt cap and never
    delivered the one behind it — ``last-delivered-id`` stopped at the first
    entry while the worker logged a retry every cycle.

    The ids are per run because the command behind completes, and a completing
    close writes a real dedupe key: a fixed id left by one run would be deduped
    by the next, never reaching the handler — which reads exactly like the bug.
    """
    slow, behind = (f"cmd-{role}-{uuid.uuid4().hex[:8]}" for role in ("slow", "behind"))
    dedupe_keys.append(FETCH_SPEC.dedupe_key(behind))
    settings = itest_settings.model_copy(update={"dedupe_ttl_seconds": DEDUPE_TTL_SECONDS})
    await real_redis.xadd(scratch_topic, make_command(slow))
    await real_redis.xadd(scratch_topic, make_command(behind))
    stop = asyncio.Event()
    seen: list[str] = []

    async def handler(command) -> None:
        seen.append(command.command_id)
        if command.command_id == behind:
            stop.set()
            return
        if len(seen) >= SLOW_ATTEMPTS_BEFORE_GIVING_UP:
            stop.set()
        await asyncio.sleep(SLOW_HANDLER_SECONDS)
        raise TransientError("provider stalled")

    await asyncio.wait_for(
        run_loop(
            client=real_redis,
            consumer=itest_consumer,
            group=GROUP,
            settings=settings,
            handler=handler,
            reporter=collected_reports(),
            spec=FETCH_SPEC,
            stop=stop,
        ),
        timeout=SLOW_ATTEMPTS_BEFORE_GIVING_UP * SLOW_HANDLER_SECONDS + SLOW_RUN_MARGIN_SECONDS,
    )

    assert seen == [slow, slow, behind]


async def test_among_slow_failing_entries_a_younger_one_is_still_retried(
    real_redis, scratch_topic, dedupe_keys, itest_consumer, itest_settings
):
    """#102's reproduction, as a test: recovery takes turns across the PEL too.

    Two slow commands fail transiently. ``stuck`` fails every time; ``recovers``
    fails once and would succeed on its next attempt. Before the fix recovery
    reclaimed from ``0-0``, where ``stuck`` — its idle clock restarted by its own
    claim and outrun by its own handler — was reclaimable at every turn, and
    ``recovers`` was delivered once and never again.
    """
    stuck, recovers = (f"cmd-{role}-{uuid.uuid4().hex[:8]}" for role in ("stuck", "recovers"))
    dedupe_keys.append(FETCH_SPEC.dedupe_key(recovers))
    settings = itest_settings.model_copy(update={"dedupe_ttl_seconds": DEDUPE_TTL_SECONDS})
    await real_redis.xadd(scratch_topic, make_command(stuck))
    await real_redis.xadd(scratch_topic, make_command(recovers))
    stop = asyncio.Event()
    seen: list[str] = []

    async def handler(command) -> None:
        seen.append(command.command_id)
        if len(seen) >= SLOW_ATTEMPTS_BEFORE_GIVING_UP:
            stop.set()
        await asyncio.sleep(SLOW_HANDLER_SECONDS)
        if command.command_id == recovers and seen.count(recovers) > 1:
            stop.set()
            return
        raise TransientError("provider stalled")

    await asyncio.wait_for(
        run_loop(
            client=real_redis,
            consumer=itest_consumer,
            group=GROUP,
            settings=settings,
            handler=handler,
            reporter=collected_reports(),
            spec=FETCH_SPEC,
            stop=stop,
        ),
        timeout=SLOW_ATTEMPTS_BEFORE_GIVING_UP * SLOW_HANDLER_SECONDS + SLOW_RUN_MARGIN_SECONDS,
    )

    assert seen == [stuck, stuck, recovers, recovers]
    assert (await real_redis.xpending(scratch_topic, GROUP))["pending"] == 1


async def test_a_read_with_nothing_to_read_blocks_for_its_window(itest_consumer):
    """The real server waits, and shutdown latency is bounded by exactly this.

    A lower bound only. An upper one would be a bet on scheduler and broker
    latency on a shared VM, which is how a suite acquires a test that fails on
    Tuesdays.
    """
    started = time.monotonic()

    assert await itest_consumer.read(count=1, block_ms=READ_BLOCK_MS) == []

    assert time.monotonic() - started >= READ_BLOCK_MS / 1000 * 0.8


async def test_a_blocking_read_wakes_as_soon_as_a_message_arrives(
    real_redis, scratch_topic, itest_consumer
):
    """A long block is not a long wait: delivery wakes the reader immediately.

    This is why a 5s ``REPLICATOR_READ_BLOCK_MS`` costs nothing under load and
    only shapes the idle case.
    """
    started = time.monotonic()
    reader = asyncio.create_task(itest_consumer.read(count=1, block_ms=5_000))
    await asyncio.sleep(0.1)
    await real_redis.xadd(scratch_topic, make_command("cmd-wake"))

    messages = await reader

    elapsed = time.monotonic() - started
    assert len(messages) == 1
    # Past the sleep, so it genuinely blocked; far short of the window, so it
    # woke on the delivery rather than on the timeout.
    assert 0.1 <= elapsed < 2.0


async def test_a_frame_that_will_not_decode_round_trips_to_the_dlq(
    real_redis, scratch_topic, itest_consumer, itest_settings
):
    """``from_wire`` raises from inside ``read``, so the DLQ copy is a re-read.

    The anomaly carries ``topic`` and ``message_id`` only — no field map — so
    the frame is fetched back by id: an entry holding only provenance would lose
    the frame itself. Nothing about that survives a broker that reports ids
    differently than the fake.
    """
    await real_redis.xadd(scratch_topic, {"event_type": "content_fetch", "payload": "not json"})

    assert await poll_once(real_redis, itest_consumer, itest_settings, group=GROUP) == []

    ((wire, provenance),) = await dlq_entries(real_redis, scratch_topic)
    assert wire["payload"] == "not json"
    assert provenance.reason == "frame failed to decode"
    assert (await real_redis.xpending(scratch_topic, GROUP))["pending"] == 0


async def test_a_poison_entry_whose_frame_is_gone_still_leaves_the_pel(
    real_redis, scratch_topic, itest_consumer
):
    """Trimmed between delivery and dead-lettering: the fallback path, live.

    A pending entry whose stream entry no longer exists is the shape that would
    otherwise wedge recovery forever — a claim that raises on a frame returns
    nothing else, so one it cannot decode and cannot copy would be re-raised on
    every pass that reached it.
    """
    await real_redis.xadd(scratch_topic, {"event_type": "content_fetch", "payload": "{"})
    with pytest.raises(BusMessageAnomaly) as excinfo:
        await itest_consumer.read(count=1, block_ms=READ_BLOCK_MS)
    await real_redis.xdel(scratch_topic, excinfo.value.message_id)

    outcome = await dead_letter_anomaly(real_redis, itest_consumer, excinfo.value)

    assert outcome is Outcome.DEAD_LETTERED
    # An empty field map, which a real XADD refused before co-core 0.19.1 (#116):
    # the entry is provenance alone, and that is what names the lost frame.
    ((wire, provenance),) = await dlq_entries(real_redis, scratch_topic)
    assert wire == {}
    assert provenance.source_id == excinfo.value.message_id
    assert provenance.reason == f"frame failed to decode: {excinfo.value}"
    assert (await real_redis.xpending(scratch_topic, GROUP))["pending"] == 0


async def test_a_seeded_command_stores_a_blob_and_publishes_the_fact(
    real_redis, scratch_topic, scratch_blobs_topic, dedupe_keys, itest_settings, tmp_path
):
    """The MVP's core claim, demonstrated rather than asserted.

    ``content.fetch`` -> fetch -> fingerprint -> temp-store -> ``blob_available``,
    driven end to end against a live broker. Only the fetch is
    faked — this exists to prove the bus and storage behaviour, and a live origin
    would add flakiness rather than signal.
    """
    settings = itest_settings.model_copy(
        update={"blob_dir": tmp_path, "dedupe_ttl_seconds": DEDUPE_TTL_SECONDS}
    )

    facts = await seed_and_consume(
        real_redis,
        scratch_topic,
        scratch_blobs_topic,
        dedupe_keys,
        settings,
        tmp_path,
        "https://example.test/e2e",
    )

    (fact,) = facts
    assert fact.content_fingerprint == sha256(BODY)
    assert fact.url == "https://example.test/e2e"
    assert fact.size_bytes == len(BODY)
    # The bytes are at the URI the fact announced, not merely somewhere on disk.
    assert (
        fact.blob_uri
        == f"file://{tmp_path}/{sha256(BODY)[:2]}/{sha256(BODY)[2:4]}/{sha256(BODY)}.bin"
    )
    assert LocalBlobStore(tmp_path).open(fact.content_fingerprint) == BODY
    # The enriched fetch metadata survived a real round trip (#10). These ride
    # *inside* the payload JSON rather than as hoisted envelope keys, which is
    # the half of to_wire/from_wire the fake broker exercises least — a
    # serialization regression in a co-core bump would pass the whole unit suite
    # and only surface here.
    assert fact.status_code == 200
    assert fact.fetched_at is not None
    # Exactly one fact, and the command is off the PEL — the loop acked it.
    assert await real_redis.xlen(scratch_blobs_topic) == 1
    assert (await real_redis.xpending(scratch_topic, GROUP))["pending"] == 0


async def test_a_permanently_failing_command_publishes_a_fact_and_dead_letters(
    real_redis, scratch_topic, scratch_blobs_topic, itest_settings, tmp_path
):
    """The failure half of the loop, against the real broker (#9).

    Two surfaces, not one — the fact is the issuer's, the DLQ is the operator's —
    and the ordering between them is the part the fake cannot really prove:
    ``dead_letter`` acks inside itself, so the fact has to be on the stream by the
    time the PEL is empty. No ``dedupe_keys`` fixture here, deliberately: a
    dead-lettered command never writes one, and this asserts that too.
    """
    settings = itest_settings.model_copy(update={"blob_dir": tmp_path})
    consumer = build_consumer(real_redis, settings, topic=scratch_topic)
    await consumer.ensure_group(start_id="0")
    # A 404, captured into the FetchResult rather than raised — the co-core driver
    # does not raise on a non-2xx, so this is the shape the real byte path sees.
    handler = build_handler(
        fetcher=FakeFetcher(fetch_result(status_code=404)),
        store=LocalBlobStore(tmp_path, touch_on_rereference=True),
        client=real_redis,
        settings=settings,
        blobs_topic=scratch_blobs_topic,
    )
    stop = asyncio.Event()
    loop = asyncio.create_task(
        run_loop(
            client=real_redis,
            consumer=consumer,
            group=GROUP,
            settings=settings,
            handler=handler,
            reporter=build_failure_reporter(client=real_redis, blobs_topic=scratch_blobs_topic),
            spec=FETCH_SPEC,
            stop=stop,
        )
    )
    start_id = await last_id(real_redis, scratch_blobs_topic)
    (seeded,) = await publish(real_redis, scratch_topic, ["https://example.test/gone"])
    try:
        facts = await watch_for_facts(
            real_redis,
            scratch_blobs_topic,
            start_id,
            {seeded.command_id},
            timeout_seconds=FACT_TIMEOUT_SECONDS,
        )
    finally:
        stop.set()
        await asyncio.wait_for(loop, timeout=5)

    (fact,) = facts
    assert isinstance(fact, FetchFailedEvent)
    assert fact.command_id == seeded.command_id
    assert fact.reason == "http_status"
    assert fact.status_code == 404
    assert fact.terminal is True
    # Both surfaces, and the command is off the PEL — so the fact preceded the ack.
    assert await real_redis.xlen(dlq_name(scratch_topic)) == 1
    assert (await real_redis.xpending(scratch_topic, GROUP))["pending"] == 0
    # Nothing was stored, and no dedupe key was written for a command that failed.
    assert list(tmp_path.iterdir()) == []
    assert not await real_redis.exists(FETCH_SPEC.dedupe_key(seeded.command_id))


async def test_an_end_to_end_run_only_creates_predictable_keys(
    real_redis, scratch_topic, scratch_blobs_topic, dedupe_keys, itest_settings, tmp_path
):
    """The scratch-key promise, asserted rather than eyeballed.

    This suite shares a broker with whatever else uses the scratch database, and
    what makes it safe to run is that everything it creates is named predictably
    and cleaned up. Two namespaces, and only two: the ``replicator.itest.*``
    streams the fixtures own, and the ``replicator:cmd:*`` dedupe keys the loop
    itself writes — those carry a constant prefix from ``src.worker.loop``, out
    of the stream sweeper's reach, so ``dedupe_keys`` deletes them instead.

    A key outside both namespaces is a housekeeping bug: it outlives the run, and
    on a shared database nobody can tell whose it was.
    """
    settings = itest_settings.model_copy(
        update={"blob_dir": tmp_path, "dedupe_ttl_seconds": DEDUPE_TTL_SECONDS}
    )
    before = await keyspace(real_redis)

    await seed_and_consume(
        real_redis,
        scratch_topic,
        scratch_blobs_topic,
        dedupe_keys,
        settings,
        tmp_path,
        "https://example.test/keyspace",
    )

    created = await keyspace(real_redis) - before
    # Not merely "nothing unexpected": a run that created nothing at all would
    # satisfy a subset check while proving the loop never ran.
    assert created
    assert not [
        key
        for key in created
        if not (key.startswith("replicator.itest.") or key.startswith(DEDUPE_KEY_PREFIX))
    ]


async def test_a_credentialed_frame_is_scoped_per_hop_against_a_live_broker(
    real_redis, scratch_topic, scratch_blobs_topic, dedupe_keys, itest_settings, tmp_path
):
    """#216 end to end: a seeded reference, resolved on the host, sent in scope only.

    The real driver and the worker's scope transport over a mock origin, so the hops
    are observable. Two commands: one redirected within the binding's host, which
    stores a blob with the credential on both hops; one redirected off it, which
    closes ``credential_refused`` with the off-scope host never contacted. Then every
    scratch stream is searched for the value.
    """
    value = "planted-itest-value-5be0"  # never a real credential; a tripwire
    seen: list[httpx.Request] = []

    def origin(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        if request.url.path == "/in":
            return httpx.Response(302, headers={"location": "/landed"})
        if request.url.path == "/out":
            return httpx.Response(302, headers={"location": "https://elsewhere.example/"})
        return httpx.Response(200, content=BODY, headers={"content-type": "text/html"})

    table = FetchCredentialTable(
        MappingProxyType(
            {
                "fetch-itest": FetchCredential(
                    header="x-api-key",
                    hosts=frozenset({"api.example"}),
                    value=SecretStr(value),
                    value_file="/scratch",
                )
            }
        )
    )
    settings = itest_settings.model_copy(
        update={"blob_dir": tmp_path, "dedupe_ttl_seconds": DEDUPE_TTL_SECONDS}
    )
    consumer = build_consumer(real_redis, settings, topic=scratch_topic)
    await consumer.ensure_group(start_id="0")
    client = httpx.AsyncClient(
        transport=CommandScopeTransport(httpx.MockTransport(origin)),
        cookies=never_storing_cookies(),
        follow_redirects=True,
    )
    handler = build_handler(
        fetcher=AsyncFetchDriver(client),
        store=LocalBlobStore(tmp_path, touch_on_rereference=True),
        client=real_redis,
        settings=settings,
        blobs_topic=scratch_blobs_topic,
        credentials=table,
    )
    stop = asyncio.Event()
    loop = asyncio.create_task(
        run_loop(
            client=real_redis,
            consumer=consumer,
            group=GROUP,
            settings=settings,
            handler=handler,
            reporter=build_failure_reporter(client=real_redis, blobs_topic=scratch_blobs_topic),
            spec=FETCH_SPEC,
            stop=stop,
        )
    )
    start_id = await last_id(real_redis, scratch_blobs_topic)
    seeded = await publish(
        real_redis,
        scratch_topic,
        ["https://api.example/in", "https://api.example/out"],
        credential_headers={"X-Api-Key": "fetch-itest"},
    )
    dedupe_keys.extend(FETCH_SPEC.dedupe_key(s.command_id) for s in seeded)
    try:
        facts = await watch_for_facts(
            real_redis,
            scratch_blobs_topic,
            start_id,
            {s.command_id for s in seeded},
            timeout_seconds=FACT_TIMEOUT_SECONDS,
        )
    finally:
        stop.set()
        await asyncio.wait_for(loop, timeout=5)
        await client.aclose()

    by_command = {fact.command_id: fact for fact in facts}
    stored, refused = (by_command[s.command_id] for s in seeded)
    assert stored.content_fingerprint == sha256(BODY)
    assert isinstance(refused, FetchFailedEvent)
    assert refused.reason == "credential_refused"
    assert refused.terminal is True
    assert [(r.url.host, r.url.path, r.headers.get("x-api-key")) for r in seen] == [
        ("api.example", "/in", value),
        ("api.example", "/landed", value),
        ("api.example", "/out", value),
    ]
    for topic in (scratch_topic, scratch_blobs_topic, dlq_name(scratch_topic)):
        assert value not in str(await real_redis.xrange(topic)), topic
