"""The policy reader against a live broker (#19).

Split off by *environment* rather than concern, which is the one axis that earns
its own file: what these assert is what fakeredis cannot attest to — that the
groupless read really blocks, and that tailing this stream leaves no consumer
group behind on it.

Everything runs on ``replicator.itest.*`` scratch keys. The real
``content.fetch-policy`` is a live stream whose entries the running service
applies to its own pacing.
"""

import asyncio
import time
import uuid
from collections.abc import AsyncGenerator

import pytest
from co_core.pure.adapters.bus import streams
from co_core.pure.adapters.bus.envelope import to_wire
from co_core.pure.models.changes import FetchPolicyState

import src.worker.fetch_wiring
import src.worker.main
from src.core.config import get_settings
from src.worker.main import run
from src.worker.policy import (
    FetchPolicyMap,
    build_policy_reader,
    replay_policies,
    run_policy_reader,
)
from tests.worker.conftest import now

pytestmark = pytest.mark.integration

DEFAULT = 1.0


@pytest.fixture
async def policy_topic(real_redis) -> AsyncGenerator[str]:
    """A per-test policy stream key, deleted afterwards.

    No ``.dlq`` sibling to clean up, unlike ``scratch_topic``: this stream has no
    consumer group, so nothing here can dead-letter.
    """
    topic = f"replicator.itest.{uuid.uuid4().hex}"
    try:
        yield topic
    finally:
        await real_redis.delete(topic)


@pytest.fixture
def settings(monkeypatch):
    monkeypatch.setenv("REPLICATOR_READ_BLOCK_MS", "300")
    get_settings.cache_clear()
    return get_settings()


async def publish(client, topic: str, host: str, min_interval_seconds: float) -> None:
    await client.xadd(
        topic,
        to_wire(
            FetchPolicyState(
                occurred_at=now(),
                host=host,
                min_interval_seconds=min_interval_seconds,
                generation=1,
            )
        ),
    )


async def test_replay_then_tail_against_a_real_stream(real_redis, policy_topic, settings):
    """The boot sequence end to end: everything already published, then everything after."""
    await publish(real_redis, policy_topic, "before.test", 30.0)
    reader = build_policy_reader(real_redis, topic=policy_topic)
    policies = FetchPolicyMap(DEFAULT)

    await replay_policies(reader, policies, stop=asyncio.Event())
    assert policies.interval_for("before.test") == 30.0

    stop = asyncio.Event()
    task = asyncio.create_task(
        run_policy_reader(reader, policies=policies, settings=settings, stop=stop)
    )
    try:
        await publish(real_redis, policy_topic, "after.test", 5.0)
        async with asyncio.timeout(5):
            # Polled: the map is plain state with nothing to signal on.
            while policies.interval_for("after.test") is None:  # noqa: ASYNC110
                await asyncio.sleep(0.01)
    finally:
        stop.set()
        await task

    assert policies.interval_for("after.test") == 5.0


async def test_tailing_the_stream_creates_no_consumer_group(real_redis, policy_topic, settings):
    """The invariant the driver exists to protect.

    Every worker needs every message, so there is no group to compete over — and
    a group here would grow a PEL that nothing acks and nothing drains, on a
    stream the producer republishes onto periodically.
    """
    await publish(real_redis, policy_topic, "slow.test", 30.0)
    reader = build_policy_reader(real_redis, topic=policy_topic)
    policies = FetchPolicyMap(DEFAULT)
    await replay_policies(reader, policies, stop=asyncio.Event())

    stop = asyncio.Event()
    task = asyncio.create_task(
        run_policy_reader(reader, policies=policies, settings=settings, stop=stop)
    )
    await asyncio.sleep(0.1)
    stop.set()
    await task

    assert await real_redis.xinfo_groups(policy_topic) == []


async def test_the_read_really_blocks(real_redis, policy_topic, settings):
    """fakeredis cannot attest to this, and a read that returned immediately
    would spin the tail against the broker for as long as the worker is up."""
    await real_redis.xadd(
        policy_topic,
        to_wire(
            FetchPolicyState(
                occurred_at=now(), host="seed.test", min_interval_seconds=1.0, generation=1
            )
        ),
    )
    reader = build_policy_reader(real_redis, topic=policy_topic)
    # read, not replay: the module removed `replay` from its seam as unsafe
    # (CR #1), so nothing here should demonstrate the call (CR #18).
    await reader.read(count=1)

    started = time.monotonic()
    assert await reader.read(count=1, block_ms=500) == []

    assert time.monotonic() - started >= 0.4


async def test_shutdown_is_bounded_by_the_poll_window(real_redis, policy_topic, settings):
    """The tail rides the same stop event as the consume loop and blocks for the
    same configured window, so it adds no term to ``TimeoutStopSec`` — the two
    block concurrently and the worst case is the larger of them, not the sum."""
    reader = build_policy_reader(real_redis, topic=policy_topic)
    stop = asyncio.Event()
    task = asyncio.create_task(
        run_policy_reader(reader, policies=FetchPolicyMap(DEFAULT), settings=settings, stop=stop)
    )
    await asyncio.sleep(0.05)

    started = time.monotonic()
    stop.set()
    await task

    # settings pins REPLICATOR_READ_BLOCK_MS to 300ms; the margin is scheduling.
    assert time.monotonic() - started < 2.0


async def test_a_malformed_frame_on_a_real_stream_is_skipped(real_redis, policy_topic):
    """With no group there is no ack to move past one — the cursor has to be
    forced, or every policy published after it is permanently unreachable.

    The frame ahead of the poison is what makes this more than a smoke test
    (CR #1): a replay that surfaces messages only on a clean finish loses it,
    silently, with the cursor already past it.
    """
    await publish(real_redis, policy_topic, "ahead.test", 5.0)
    await real_redis.xadd(policy_topic, {"not": "a frame"})
    await publish(real_redis, policy_topic, "behind.test", 30.0)
    policies = FetchPolicyMap(DEFAULT)

    await replay_policies(
        build_policy_reader(real_redis, topic=policy_topic), policies, stop=asyncio.Event()
    )

    assert policies.interval_for("ahead.test") == 5.0
    assert policies.interval_for("behind.test") == 30.0


async def test_run_replays_the_named_policy_stream_into_the_byte_path(
    real_redis, policy_topic, monkeypatch, tmp_path
):
    """The assembled worker, against a live stream — and the only caller that
    moves ``policy_topic`` (CR #27).

    Every other test here drives ``replay_policies`` or ``run_policy_reader``
    directly, and the two in ``test_main.py`` that cover the wiring stub the
    broker. Between them nothing proved that ``run()`` points the reader at a
    real stream, replays it, and hands the resulting lookup to the byte path —
    which is the whole feature, and the composition a defaulted ``policy_topic``
    exists to make testable.

    The consume loop is stubbed so the run terminates; the handler is built for
    real, so the pacer asserted below is the one a fetch (and a capture) would
    consult.
    """
    monkeypatch.setenv("REPLICATOR_BLOB_DIR", str(tmp_path / "blobs"))
    monkeypatch.setenv("REPLICATOR_CONSUMER_GROUP", "replicator.itest")
    monkeypatch.setenv("REPLICATOR_CONSUMER_NAME", "replicator@itest")
    # Both names, because the override is per group since CR round 1: setting only
    # the fetch one leaves the replicate loop on its derived `replicator-replicate-1`
    # — the name the live unit registers under. Harmless today (`real_redis` refuses
    # db 0, so production is unreachable whatever the consumer is called, and no
    # integration test delivers a replicate command) but the `itest` marker is the
    # convention `docs/TESTING.md` builds its scratch promise on, and a consumer
    # registration is not a key, so nothing would ever sweep one that lacked it.
    monkeypatch.setenv("REPLICATOR_REPLICATE_CONSUMER_NAME", "replicator@itest-replicate")
    monkeypatch.setenv("REPLICATOR_READ_BLOCK_MS", "50")
    monkeypatch.delenv("REPLICATOR_BROWSER_FETCH_ENABLED", raising=False)
    # Pinned rather than inherited: the fallback must sit well below the published
    # 30 s for the two hosts' waits to tell a replayed policy from no policy, and
    # a shell that exported a stricter one would fail the precondition, not the
    # wiring (#175 CR 4).
    monkeypatch.setenv("REPLICATOR_MIN_HOST_INTERVAL_SECONDS", "1.0")
    get_settings.cache_clear()
    monkeypatch.setattr("redis.asyncio.Redis.from_url", lambda *a, **kw: real_redis)
    await publish(real_redis, policy_topic, "slow.test", 30.0)

    seen = {}
    real_build_handler = src.worker.fetch_wiring.build_handler

    def recording_build_handler(**kwargs):
        # The pacer, not `policy`: since #138 the map reaches the byte path inside
        # the `HostPacer` that fetch and capture share. `build_handler` still
        # *accepts* `policy`, so a recorder keyed on it fails on a KeyError
        # rather than on an assertion, and only where this file runs (#175).
        seen["pacer"] = kwargs["pacer"]
        # The other byte-path kwarg `run` decides (#63). Keyed, so a rename fails
        # here as well as in `test_main_capture.py`'s default-suite recorder.
        seen["browser_fetcher"] = kwargs["browser_fetcher"]
        return real_build_handler(**kwargs)

    async def stubbed_run_loop(**kwargs):
        """Returns immediately, which is what winds the run down."""

    monkeypatch.setattr("src.worker.fetch_wiring.build_handler", recording_build_handler)
    monkeypatch.setattr("src.worker.main.run_loop", stubbed_run_loop)

    try:
        async with asyncio.timeout(10):
            await run(asyncio.Event(), policy_topic=policy_topic)
    finally:
        # run() is hard-wired to the real command stream, so on the scratch
        # database it leaves a `content.fetch` key the itest fixtures do not own.
        await real_redis.delete(streams.CONTENT_FETCH)

    # Not just "a policy was applied": the interval the byte path's pacer reports
    # after a request is the published one, which is the end of the chain this
    # feature is. Asked through `record`/`wait_seconds`, the pacer's public
    # surface, so the assertion also covers the floor's resolution. Bounds, not
    # equality, because the clock moves between the two calls.
    pacer = seen["pacer"]
    pacer.record("https://slow.test/")
    assert 29.0 < pacer.wait_seconds("https://slow.test/") <= 30.0
    pacer.record("https://unpublished.test/")
    assert 0.0 < pacer.wait_seconds("https://unpublished.test/") <= 1.0
    # Off by default: a browser command on this worker is parked, never fetched over HTTP.
    assert seen["browser_fetcher"] is None
