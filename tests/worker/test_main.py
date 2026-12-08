"""Worker scaffold: the consumer is wired to the command stream and its group.

Assertions read the broker's own view (``xinfo_*``) rather than the consumer's
attributes — co-core keeps those private, and the observable Redis state is the
contract that actually matters for competing consumers and crash recovery.
"""

import asyncio
import errno
import hashlib
import json
import logging
import os
import signal
import ssl
import stat
import tempfile
import threading
import time
from pathlib import Path
from types import SimpleNamespace

import httpx
import pytest
from co_core.effects.fetch import FetchResult
from co_core.pure.adapters.bus import streams
from co_core.pure.adapters.bus.envelope import to_wire
from co_core.pure.models.changes import FetchPolicyState
from co_core.pure.util.hashing import sha256
from co_core_sync.drivers.blobstore import LocalBlobStore
from redis.exceptions import ConnectionError as RedisConnectionError
from redis.exceptions import NoPermissionError

import src.worker.main
import src.worker.main as main_module
import src.worker.retention
from src.core.config import Settings, get_settings
from src.core.logging import configure_logging
from src.storage.local_store import SweepSafeLocalBlobStore
from src.storage.sweeper import SweepResult
from src.worker.egress import (
    RESOLVE_TIMEOUT_SECONDS,
    BodyCeilingTransport,
    CommandScopeTransport,
    GuardedTransport,
)
from src.worker.main import (
    build_consumer,
    build_fetch_client,
    consumer_name_for,
    install_signal_handlers,
    remove_signal_handlers,
    resolve_consumer_name,
    run,
    warn_if_unreachable,
)
from src.worker.tls import ChainCompleter, verify_context
from tests.worker.conftest import make_command, now


@pytest.fixture(autouse=True)
def _short_poll_window(monkeypatch):
    """Shrink the blocking-read window for every ``run()`` test in this module.

    ``run()`` builds its own settings, so ``worker_env``'s window never reaches
    it. fakeredis honours ``block`` on both the policy reader's ``XREAD`` (#19)
    and, since 2.41.0, the consume loop's ``XREADGROUP`` (#262), so without this
    every shutdown waits out a full poll window. On a live broker both block
    concurrently and the worst case is the larger of the two, which is what
    ``TimeoutStopSec`` is already sized for.
    """
    monkeypatch.setenv("REPLICATOR_READ_BLOCK_MS", "50")
    get_settings.cache_clear()


# How long the end-to-end byte-path test waits for its fact to land. A liveness
# bound, not a latency assertion: generous enough that a loaded machine does not
# trip it, finite so a genuine hang still ends the run (CR round 1).
BYTE_PATH_DEADLINE_SECONDS = 30.0


def _ended_by_the_loop(monkeypatch) -> asyncio.Event:
    """A stop event that is *not* pre-set; the stubbed consume loop ends the run.

    The three ``worker ready`` assertions need this rather than ``_stopped()``
    since CR 4: the line is now suppressed when a shutdown has already been
    requested, so a pre-set event correctly produces no line to assert on. The
    precedent is ``test_the_policy_map_is_rebuilt_before_the_consume_loop_starts``,
    which reached for it when the replay started honouring the stop event.
    """

    async def stub_run_loop(**kwargs):
        return None

    monkeypatch.setattr("src.worker.main.run_loop", stub_run_loop)
    return asyncio.Event()


def _stopped() -> asyncio.Event:
    """A pre-set stop event: run() does its startup work, then returns.

    Scaffold assertions (group, blob dir, log level) are about what happens
    before the loop, so they must not depend on a message ever arriving.
    """
    stop = asyncio.Event()
    stop.set()
    return stop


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


async def test_run_creates_the_group_and_closes_its_client(monkeypatch, fake_redis, tmp_path):
    """run() owns the client lifetime — the co-core driver never closes it."""
    monkeypatch.setenv("REPLICATOR_BLOB_DIR", str(tmp_path / "blobs"))
    monkeypatch.setattr("src.worker.main.Redis.from_url", lambda *a, **kw: fake_redis)

    await run(_stopped())

    groups = await fake_redis.xinfo_groups(streams.CONTENT_FETCH)
    assert [g["name"] for g in groups] == [b"replicator.fetch"]


def _broker_down_at_boot(monkeypatch, fake_redis, *errors: Exception) -> list[str]:
    """Make the first ``len(errors)`` group creations raise; return every attempt's stream."""
    remaining = list(errors)
    attempts: list[str] = []
    real_create = fake_redis.xgroup_create

    async def flaky_create(name, *args, **kwargs):
        attempts.append(name)
        if remaining:
            raise remaining.pop(0)
        return await real_create(name, *args, **kwargs)

    monkeypatch.setattr(fake_redis, "xgroup_create", flaky_create)
    monkeypatch.setenv("REPLICATOR_ERROR_BACKOFF_BASE_SECONDS", "0.001")
    monkeypatch.setenv("REPLICATOR_ERROR_BACKOFF_MAX_SECONDS", "0.001")
    get_settings.cache_clear()
    return attempts


async def test_run_rides_out_a_broker_that_is_down_at_boot(monkeypatch, fake_redis, tmp_path):
    """#133: a start that boots into a down broker must not exit on its first call.

    Each group's creation fails before it succeeds, so every ``ensure_group`` in
    ``run()`` is wired through the retry, not only the first.
    """
    monkeypatch.setenv("REPLICATOR_BLOB_DIR", str(tmp_path / "blobs"))
    monkeypatch.setenv("REPLICATOR_PERSIST_ENABLED", "true")
    monkeypatch.setenv("REPLICATOR_PERMANENT_BUCKET", "co-gcs-test-permanent")
    monkeypatch.setattr("src.worker.main.Redis.from_url", lambda *a, **kw: fake_redis)
    monkeypatch.setattr("src.worker.main.build_permanent_stores", lambda settings: (object(),))
    refused = RedisConnectionError("Error 111 connecting to co-broker:6379. Connection refused.")
    attempts = _broker_down_at_boot(monkeypatch, fake_redis, *(refused for _ in range(6)))

    await run(_ended_by_the_loop(monkeypatch))

    for topic in (streams.CONTENT_FETCH, streams.CONTENT_REPLICATE, streams.CONTENT_PERSIST):
        assert len(await fake_redis.xinfo_groups(topic)) == 1
    assert len(attempts) == 9


async def test_a_sigterm_during_the_boot_backoff_ends_run_cleanly(
    monkeypatch, fake_redis, tmp_path, capsys
):
    """A stop while boot waits for the broker is a shutdown, not a boot failure.

    The remaining groups are not attempted: the loops see the same event and
    never read, so creating them would be a broker call for nothing. Nor is the
    replay, whose summary would report an empty map it never rebuilt (#133 CR 1).
    """
    monkeypatch.setenv("REPLICATOR_BLOB_DIR", str(tmp_path / "blobs"))
    monkeypatch.setattr("src.worker.main.Redis.from_url", lambda *a, **kw: fake_redis)
    attempts = _broker_down_at_boot(monkeypatch, fake_redis, RedisConnectionError("refused"))

    async def sigterm_while_parked(event: asyncio.Event, seconds: float) -> None:
        event.set()

    monkeypatch.setattr("src.worker.loop.park", sigterm_while_parked)

    root = logging.getLogger()
    saved_handlers, saved_level = root.handlers[:], root.level
    try:
        await run(asyncio.Event())
        out = capsys.readouterr().out
    finally:
        root.handlers, root.level = saved_handlers, saved_level

    assert attempts == [streams.CONTENT_FETCH]
    assert "fetch policy" not in out
    assert "worker stopped" in out


async def test_run_still_fails_fast_on_an_ungranted_stream(monkeypatch, fake_redis, tmp_path):
    """broker#64: boot's ``XGROUP CREATE … MKSTREAM`` refusal is not an outage."""
    monkeypatch.setenv("REPLICATOR_BLOB_DIR", str(tmp_path / "blobs"))
    monkeypatch.setattr("src.worker.main.Redis.from_url", lambda *a, **kw: fake_redis)
    attempts = _broker_down_at_boot(
        monkeypatch, fake_redis, NoPermissionError("No permissions to access a key")
    )

    with pytest.raises(NoPermissionError):
        await run(_ended_by_the_loop(monkeypatch))
    assert attempts == [streams.CONTENT_FETCH]


async def test_run_creates_the_blob_dir(monkeypatch, fake_redis, tmp_path):
    """systemd's StateDirectory makes the parent only — the leaf is ours (CR #3)."""
    blob_dir = tmp_path / "state" / "blobs"
    monkeypatch.setenv("REPLICATOR_BLOB_DIR", str(blob_dir))
    monkeypatch.setattr("src.worker.main.Redis.from_url", lambda *a, **kw: fake_redis)
    assert not blob_dir.exists()

    await run(_stopped())

    assert blob_dir.is_dir()


async def test_run_tolerates_an_existing_blob_dir(monkeypatch, fake_redis, tmp_path):
    """Restarts must not fail on a directory the previous run created."""
    blob_dir = tmp_path / "blobs"
    blob_dir.mkdir()
    (blob_dir / "keep-me").write_bytes(b"prior content")
    monkeypatch.setenv("REPLICATOR_BLOB_DIR", str(blob_dir))
    monkeypatch.setattr("src.worker.main.Redis.from_url", lambda *a, **kw: fake_redis)

    await run(_stopped())

    assert (blob_dir / "keep-me").read_bytes() == b"prior content"


async def test_unusable_blob_dir_is_logged_then_raised(monkeypatch, fake_redis, tmp_path, capsys):
    """An unusable path must fail on boot, structurally — not as a bare traceback."""
    blocker = tmp_path / "not-a-dir"
    blocker.write_bytes(b"")
    monkeypatch.setenv("REPLICATOR_BLOB_DIR", str(blocker / "blobs"))
    monkeypatch.setattr("src.worker.main.Redis.from_url", lambda *a, **kw: fake_redis)

    root = logging.getLogger()
    saved_handlers, saved_level = root.handlers[:], root.level
    try:
        with pytest.raises(OSError):
            await run(_stopped())
        record = json.loads(
            next(
                ln
                for ln in capsys.readouterr().out.splitlines()
                if "blob directory is not usable" in ln
            )
        )
        assert record["level"] == "ERROR"
        assert record["blob_dir"] == str(blocker / "blobs")
        assert record["errno"] == errno.ENOTDIR
    finally:
        root.handlers, root.level = saved_handlers, saved_level


async def test_run_applies_the_configured_log_level(monkeypatch, fake_redis, tmp_path):
    """REPLICATOR_LOG_LEVEL reaches the root logger via run() (CR #1)."""
    monkeypatch.setenv("REPLICATOR_BLOB_DIR", str(tmp_path / "blobs"))
    monkeypatch.setenv("REPLICATOR_LOG_LEVEL", "DEBUG")
    monkeypatch.setattr("src.worker.main.Redis.from_url", lambda *a, **kw: fake_redis)

    root = logging.getLogger()
    saved_handlers, saved_level = root.handlers[:], root.level
    try:
        await run(_stopped())
        assert root.level == logging.DEBUG
    finally:
        root.handlers, root.level = saved_handlers, saved_level


async def test_sigterm_sets_the_stop_event():
    """SIGTERM must reach the loop as a stop request, not a mid-message kill."""
    stop = asyncio.Event()
    install_signal_handlers(stop)
    try:
        os.kill(os.getpid(), signal.SIGTERM)
        await asyncio.wait_for(stop.wait(), timeout=5)
    finally:
        remove_signal_handlers()


async def test_run_exits_cleanly_on_sigterm(monkeypatch, fake_redis, tmp_path):
    """End to end: an unstopped run() installs the handler and returns on SIGTERM.

    Exactly one signal is sent, and only after run() is observed to have taken
    over the disposition. Polling for that is what makes this deterministic:
    asyncio's ``remove_signal_handler`` restores ``SIG_DFL`` on the way out, so a
    signal sent speculatively — before the handler is installed or after it is
    torn down — would terminate the whole test process rather than fail one test.
    """
    monkeypatch.setenv("REPLICATOR_BLOB_DIR", str(tmp_path / "blobs"))
    monkeypatch.setattr("src.worker.main.Redis.from_url", lambda *a, **kw: fake_redis)

    def _guard(*_):
        raise AssertionError("SIGTERM arrived outside run()'s handler window")

    previous = signal.signal(signal.SIGTERM, _guard)

    task = asyncio.create_task(run())
    try:
        for _ in range(500):
            if signal.getsignal(signal.SIGTERM) is not _guard:
                break  # run() has installed its own handler
            await asyncio.sleep(0.01)
        else:
            raise AssertionError("run() never installed a SIGTERM handler")

        os.kill(os.getpid(), signal.SIGTERM)
        await asyncio.wait_for(task, timeout=5)
    finally:
        task.cancel()
        signal.signal(signal.SIGTERM, previous)


async def test_worker_ready_reports_the_outage_window(monkeypatch, fake_redis, tmp_path, capsys):
    """CR #22: the numbers the unit is sized against belong in the journal.

    Two of them now (CR 7): the outage window the unit's ``StartLimitIntervalSec``
    is sized against, and the whole-fetch ceiling its ``TimeoutStopSec`` sums
    (#104). Both are settings a deployment can widen, and neither is visible
    anywhere else at boot.
    """
    monkeypatch.setenv("REPLICATOR_BLOB_DIR", str(tmp_path / "blobs"))
    monkeypatch.setattr("src.worker.main.Redis.from_url", lambda *a, **kw: fake_redis)
    stop = _ended_by_the_loop(monkeypatch)

    root = logging.getLogger()
    saved_handlers, saved_level = root.handlers[:], root.level
    try:
        await run(stop)
        record = json.loads(
            next(ln for ln in capsys.readouterr().out.splitlines() if "worker ready" in ln)
        )
    finally:
        root.handlers, root.level = saved_handlers, saved_level

    assert record["worst_case_outage_seconds"] == get_settings().worst_case_outage_seconds
    assert record["max_fetch_seconds"] == get_settings().max_fetch_seconds


async def test_worker_ready_names_both_consumers(monkeypatch, fake_redis, tmp_path, capsys):
    """One name per group in the journal, because there is no longer just one.

    The line used to carry ``settings.consumer_name``, which is now the *override*
    and unset on every host — logging it would print ``null`` and leave an operator
    reading ``XINFO`` with nothing to match against (#77).
    """
    monkeypatch.setenv("REPLICATOR_BLOB_DIR", str(tmp_path / "blobs"))
    monkeypatch.delenv("REPLICATOR_CONSUMER_NAME", raising=False)
    monkeypatch.setattr("src.worker.main.Redis.from_url", lambda *a, **kw: fake_redis)
    get_settings.cache_clear()
    stop = _ended_by_the_loop(monkeypatch)

    root = logging.getLogger()
    saved_handlers, saved_level = root.handlers[:], root.level
    try:
        await run(stop)
        record = json.loads(
            next(ln for ln in capsys.readouterr().out.splitlines() if "worker ready" in ln)
        )
    finally:
        root.handlers, root.level = saved_handlers, saved_level

    assert record["consumer"] == "replicator-fetch-1"
    assert record["replicate_consumer"] == "replicator-replicate-1"


async def test_worker_ready_follows_the_policy_replay(monkeypatch, fake_redis, tmp_path, capsys):
    """ "Ready" has to mean the consume loops are about to read (#85).

    Logged before the boot replay, it said so 950 seconds early on the live
    host: an operator saw both groups and both consumer names in the journal
    while the broker showed a single non-blocking `xread` and no blocked
    `xreadgroup` at all, which reads as starvation rather than as a worker
    still warming up. The replay's own start line covers the window.
    """
    monkeypatch.setenv("REPLICATOR_BLOB_DIR", str(tmp_path / "blobs"))
    monkeypatch.setattr("src.worker.main.Redis.from_url", lambda *a, **kw: fake_redis)
    stop = _ended_by_the_loop(monkeypatch)

    root = logging.getLogger()
    saved_handlers, saved_level = root.handlers[:], root.level
    try:
        await run(stop)
        lines = capsys.readouterr().out.splitlines()
    finally:
        root.handlers, root.level = saved_handlers, saved_level

    replayed = next(i for i, ln in enumerate(lines) if "fetch policy replay complete" in ln)
    ready = next(i for i, ln in enumerate(lines) if "worker ready" in ln)
    assert replayed < ready


async def test_worker_ready_is_not_claimed_after_a_shutdown_request(
    monkeypatch, fake_redis, tmp_path, capsys
):
    """A SIGTERM landing during the replay must not be followed by "ready" (CR 4).

    `replay_policies` honours the stop event and returns early, so moving the
    line after it (#85) put the interruptible window *before* the claim rather
    than after it: the journal read `replaying… -> worker ready -> worker
    stopped`. That is a smaller instance of the falsity the move removed.
    """
    monkeypatch.setenv("REPLICATOR_BLOB_DIR", str(tmp_path / "blobs"))
    monkeypatch.setattr("src.worker.main.Redis.from_url", lambda *a, **kw: fake_redis)

    root = logging.getLogger()
    saved_handlers, saved_level = root.handlers[:], root.level
    try:
        await run(_stopped())
        out = capsys.readouterr().out
    finally:
        root.handlers, root.level = saved_handlers, saved_level

    assert "worker ready" not in out
    # And the run still closes cleanly rather than skipping its shutdown line.
    assert "worker stopped" in out


async def test_run_closes_the_fetch_driver(monkeypatch, fake_redis, tmp_path):
    """The driver owns an httpx client; leaking it leaks sockets across restarts.

    Symmetric with the Redis client: ``run()`` owns both for the worker's
    lifetime and releases both on the way out, including when the loop raised.
    """
    monkeypatch.setenv("REPLICATOR_BLOB_DIR", str(tmp_path / "blobs"))
    monkeypatch.setattr("src.worker.main.Redis.from_url", lambda *a, **kw: fake_redis)

    closed = []

    clients = []

    class RecordingDriver:
        def __init__(self, client):
            # The run() seam passes the guarded client (#95); a stub that took
            # no argument would make this test pass while the worker fetched
            # through an unguarded one.
            assert isinstance(client._transport, CommandScopeTransport)
            assert isinstance(client._transport._inner, GuardedTransport)
            clients.append(client)

        async def execute(self, effect):
            raise AssertionError("no fetch expected in this test")

        async def aclose(self):
            closed.append(True)

    monkeypatch.setattr("src.worker.main.AsyncFetchDriver", RecordingDriver)

    await run(_stopped())

    assert closed == [True]
    # **The driver closing is not the client closing** (CR 1). ``AsyncFetchDriver``
    # releases its client only when it built it, so a run that injects one must
    # release it itself — and a stub driver, which is what every test here uses,
    # cannot show that. This is the assertion that would have caught the leak.
    assert [client.is_closed for client in clients] == [True]


class _PageDriver:
    """A fetch driver that answers every command with the same small page."""

    def __init__(self, client):
        self._client = client

    async def execute(self, effect):
        return FetchResult(
            content=b"page bytes",
            status_code=200,
            headers={"content-type": "text/plain"},
            duration_ms=3,
            fetcher_used="http",
        )

    async def aclose(self):
        return None


async def _run_until_published(monkeypatch, fake_redis, blob_dir, *, gave_up=lambda: False):
    """Run the worker over one command until its ``blob_available`` lands; whether it did.

    The bound is wall clock, so a loaded machine used to trip it silently: the
    old spelling set ``stop`` on timeout exactly as it did on success, and the
    test then died in ``LocalBlobStore.open`` with a bare ``FileNotFoundError``
    that reads as a byte-path regression rather than the timeout it was. Set
    generously — this is a liveness bound, not a latency assertion (CR round 1).
    ``gave_up`` ends the wait early, for a test that already knows it failed.
    """
    monkeypatch.setenv("REPLICATOR_BLOB_DIR", str(blob_dir))
    monkeypatch.setenv("REPLICATOR_CONSUMER_START_ID", "0")
    monkeypatch.setattr("src.worker.main.Redis.from_url", lambda *a, **kw: fake_redis)
    monkeypatch.setattr("src.worker.main.AsyncFetchDriver", _PageDriver)
    await fake_redis.xadd(streams.CONTENT_FETCH, make_command("cmd-wired"))

    stop = asyncio.Event()
    published = asyncio.Event()

    async def stop_once_published():
        try:
            deadline = time.monotonic() + BYTE_PATH_DEADLINE_SECONDS
            while time.monotonic() < deadline and not gave_up():
                if await fake_redis.exists(streams.CONTENT_BLOBS):
                    published.set()
                    return
                await asyncio.sleep(0.01)
        finally:
            # In a ``finally`` so a timeout still releases ``run()``; leaving it
            # blocked would hang the gather rather than fail the assertion below.
            stop.set()

    await asyncio.gather(run(stop), stop_once_published())
    return published.is_set()


async def test_run_dispatches_to_the_byte_path(monkeypatch, fake_redis, tmp_path):
    """The loop must be wired to the real handler, not the placeholder logger.

    Asserted end to end: a command on the stream produces a blob on disk and a
    fact on ``content.blobs``. Without this, every piece could pass its own unit
    tests while ``run()`` still dispatched to ``log_only_handler``.
    """
    blob_dir = tmp_path / "blobs"

    published = await _run_until_published(monkeypatch, fake_redis, blob_dir)

    assert published, (
        f"content.blobs never appeared within {BYTE_PATH_DEADLINE_SECONDS}s — the byte "
        "path did not complete. On a loaded machine that is this bound expiring, not a "
        "regression; check the machine before hunting in run()."
    )

    fingerprint = sha256(b"page bytes")
    assert LocalBlobStore(blob_dir).open(fingerprint) == b"page bytes"
    assert await fake_redis.xlen(streams.CONTENT_BLOBS) == 1


async def test_the_boot_sweep_landing_inside_the_first_store_does_not_fail_it(
    monkeypatch, fake_redis, tmp_path
):
    """The flake above, forced (#159): fetch and capture share this store and this sweep.

    The boot sweep and the first command's store run on two threads at once.
    Left to chance, the sweep landed between the store making the shard and
    putting its temporary in about one run in fifty, ``rmdir``ed the still-empty
    shard, and the command waited a full reclaim — past the deadline above. Here
    two events pin the sweep into exactly that gap, every run.
    """
    import co_core_sync.drivers.blobstore.local as shared_local

    shard_made = threading.Event()
    swept = threading.Event()
    failures: list[BaseException] = []
    real_sweep = src.worker.retention.sweep
    real_mkstemp = shared_local.tempfile.mkstemp

    def sweep_inside_the_store(root, **kwargs):
        if not swept.is_set():
            shard_made.wait(timeout=10)
        try:
            return real_sweep(root, **kwargs)
        finally:
            swept.set()

    def mkstemp_after_the_sweep(*args, **kwargs):
        if not shard_made.is_set():
            shard_made.set()
            swept.wait(timeout=10)
        try:
            return real_mkstemp(*args, **kwargs)
        except FileNotFoundError as exc:
            failures.append(exc)
            raise

    monkeypatch.setattr("src.worker.retention.sweep", sweep_inside_the_store)
    monkeypatch.setattr(shared_local, "tempfile", SimpleNamespace(mkstemp=mkstemp_after_the_sweep))

    published = await _run_until_published(
        monkeypatch, fake_redis, tmp_path / "blobs", gave_up=lambda: bool(failures)
    )

    assert swept.is_set() and shard_made.is_set()  # the interleaving really happened
    assert failures == []
    assert published


async def test_an_unreachable_blob_dir_is_warned_about(monkeypatch, fake_redis, tmp_path, capsys):
    """The store leaves a pre-existing directory's mode alone — so say when it blocks readers.

    The failure this catches has no local symptom: blobs store, the fact
    publishes, and only the consuming service notices that blob_uri cannot be
    opened. A warning, not an error — a single-user deployment is legitimate.
    """
    blob_dir = tmp_path / "blobs"
    blob_dir.mkdir(mode=0o700)
    monkeypatch.setenv("REPLICATOR_BLOB_DIR", str(blob_dir))
    monkeypatch.setattr("src.worker.main.Redis.from_url", lambda *a, **kw: fake_redis)

    root = logging.getLogger()
    saved_handlers, saved_level = root.handlers[:], root.level
    try:
        await run(_stopped())
        record = json.loads(
            next(
                ln
                for ln in capsys.readouterr().out.splitlines()
                if "not traversable by other services" in ln
            )
        )
        assert record["level"] == "WARNING"
        assert record["blocked_at"][str(blob_dir)] == "0o700"
    finally:
        root.handlers, root.level = saved_handlers, saved_level


async def test_a_traversable_blob_dir_is_not_among_the_blocked_levels(
    monkeypatch, fake_redis, tmp_path, capsys
):
    """Asserted per level, not on the warning's absence.

    Any test tree lives under pytest's own ``tmp_path`` root, which is 0700 by
    design — so the walk legitimately reports it, and "no warning at all" is not
    an assertion this environment can make. The deployed chain
    (``/var``, ``/var/lib``, systemd's ``StateDirectory``) is 0755 throughout.
    """
    blob_dir = tmp_path / "blobs"
    monkeypatch.setenv("REPLICATOR_BLOB_DIR", str(blob_dir))
    monkeypatch.setattr("src.worker.main.Redis.from_url", lambda *a, **kw: fake_redis)

    root = logging.getLogger()
    saved_handlers, saved_level = root.handlers[:], root.level
    try:
        await run(_stopped())
        record = json.loads(
            next(
                ln
                for ln in capsys.readouterr().out.splitlines()
                if "not traversable by other services" in ln
            )
        )
        assert str(blob_dir) not in record["blocked_at"]
    finally:
        root.handlers, root.level = saved_handlers, saved_level


async def test_a_restrictive_ancestor_is_warned_about(monkeypatch, fake_redis, tmp_path, capsys):
    """Traversal needs +x on the whole chain, so a fine leaf is not enough.

    The likeliest shape of the mistake: an operator pre-creates the parent
    restrictively and lets the worker create the leaf underneath, which comes
    out 0755 over 0700 and looks correct if only the leaf is inspected.
    """
    parent = tmp_path / "restricted"
    parent.mkdir(mode=0o700)
    blob_dir = parent / "blobs"
    monkeypatch.setenv("REPLICATOR_BLOB_DIR", str(blob_dir))
    monkeypatch.setattr("src.worker.main.Redis.from_url", lambda *a, **kw: fake_redis)

    root = logging.getLogger()
    saved_handlers, saved_level = root.handlers[:], root.level
    try:
        await run(_stopped())
        record = json.loads(
            next(
                ln
                for ln in capsys.readouterr().out.splitlines()
                if "not traversable by other services" in ln
            )
        )
        assert stat.S_IMODE(blob_dir.stat().st_mode) == 0o755  # the leaf itself is fine
        assert str(blob_dir) not in record["blocked_at"]  # ...and would pass a leaf-only check
        assert record["blocked_at"][str(parent)] == "0o700"
    finally:
        root.handlers, root.level = saved_handlers, saved_level


def test_an_unstatable_path_does_not_raise(monkeypatch, tmp_path, capsys):
    """A diagnostic that cannot complete must not be what kills startup.

    Exercised against the helper rather than through ``run()``: patching
    ``Path.stat`` reaches ``ensure_directory`` too, which would fail earlier at
    its own guard and never reach this one.
    """

    def denied(self, *args, **kwargs):
        raise PermissionError(errno.EACCES, "Permission denied", str(self))

    configure_logging("INFO")
    monkeypatch.setattr(Path, "stat", denied)

    root = logging.getLogger()
    saved_handlers, saved_level = root.handlers[:], root.level
    try:
        warn_if_unreachable(tmp_path / "blobs")  # must return, not raise

        record = json.loads(
            next(
                ln
                for ln in capsys.readouterr().out.splitlines()
                if "could not check whether the blob directory is reachable" in ln
            )
        )
        assert record["errno"] == errno.EACCES
    finally:
        root.handlers, root.level = saved_handlers, saved_level


def test_a_fully_traversable_chain_warns_about_nothing(capsys):
    """The quiet path, which needs a directory chain pytest cannot provide.

    ``tmp_path`` lives under pytest's own 0700 root, so no path it hands out has
    a clean chain. A directory directly under ``/tmp`` (1777) does, and matches
    the deployed shape: ``/var/lib/replicator/blobs`` is 0755 the whole way up.
    """
    blob_dir = Path(tempfile.mkdtemp(prefix="replicator-reachable-"))
    os.chmod(blob_dir, 0o755)
    configure_logging("INFO")

    root = logging.getLogger()
    saved_handlers, saved_level = root.handlers[:], root.level
    try:
        capsys.readouterr()  # discard configure_logging's own output
        warn_if_unreachable(blob_dir)

        assert "not traversable" not in capsys.readouterr().out
    finally:
        root.handlers, root.level = saved_handlers, saved_level
        blob_dir.rmdir()


async def test_run_sweeps_alongside_the_consume_loop(monkeypatch, fake_redis, tmp_path):
    """Retention is a second task in the same process, not a separate unit.

    Without this the sweeper could be complete, tested, and never actually run —
    a blob directory that grows forever while every unit test passes.
    """
    blob_dir = tmp_path / "blobs"
    monkeypatch.setenv("REPLICATOR_BLOB_DIR", str(blob_dir))
    monkeypatch.setattr("src.worker.main.Redis.from_url", lambda *a, **kw: fake_redis)
    swept = []
    stop = asyncio.Event()

    def recording_sweep(root, **kwargs):
        swept.append(root)
        stop.set()
        return SweepResult()

    monkeypatch.setattr("src.worker.retention.sweep", recording_sweep)

    async with asyncio.timeout(5):
        await run(stop)

    # Both roots in the one pass: the raw tree and the captures root (#189).
    assert swept == [blob_dir.resolve(), blob_dir.resolve() / "captures"]


async def test_the_sweeper_and_the_byte_path_share_one_measurement(
    monkeypatch, fake_redis, tmp_path
):
    """Two BlobUsage instances would make the ceiling permanently unreachable.

    The sweep measures the tree and the byte path adds to it; wired to separate
    objects both are individually correct and the guard never fires. Nothing
    else observes the difference until the disk is full.
    """
    monkeypatch.setenv("REPLICATOR_BLOB_DIR", str(tmp_path / "blobs"))
    monkeypatch.setattr("src.worker.main.Redis.from_url", lambda *a, **kw: fake_redis)
    seen = {}
    real_build_handler = src.worker.main.build_handler

    def recording_build_handler(**kwargs):
        seen["handler"] = kwargs["usage"]
        return real_build_handler(**kwargs)

    async def recording_run_sweeper(**kwargs):
        seen["sweeper"] = kwargs["usage"]

    monkeypatch.setattr("src.worker.main.build_handler", recording_build_handler)
    monkeypatch.setattr("src.worker.main.run_sweeper", recording_run_sweeper)

    await run(_stopped())

    assert seen["handler"] is seen["sweeper"]


async def test_the_byte_path_and_the_policy_reader_share_one_map(monkeypatch, fake_redis, tmp_path):
    """Two ``FetchPolicyMap`` instances and the numbers never reach the pacer.

    The same failure shape as two ``BlobUsage`` instances: both halves stay
    individually correct, the worker logs policies being applied, and every host
    is still paced at the fallback with nothing observing the difference.
    """
    monkeypatch.setenv("REPLICATOR_BLOB_DIR", str(tmp_path / "blobs"))
    monkeypatch.setattr("src.worker.main.Redis.from_url", lambda *a, **kw: fake_redis)
    seen = {}
    real_build_handler = src.worker.main.build_handler

    def recording_build_handler(**kwargs):
        seen["policy"] = kwargs["pacer"]._policy
        return real_build_handler(**kwargs)

    async def recording_run_policy_reader(*args, **kwargs):
        seen["reader"] = kwargs["policies"]

    monkeypatch.setattr("src.worker.main.build_handler", recording_build_handler)
    monkeypatch.setattr("src.worker.main.run_policy_reader", recording_run_policy_reader)

    await run(_stopped())

    # The handler is given a bound method, not the map, so the identity is
    # asserted through it — which is also what proves the byte path reads the
    # instance the reader writes to.
    assert seen["policy"].__self__ is seen["reader"]


async def test_the_policy_map_is_rebuilt_before_the_consume_loop_starts(
    monkeypatch, fake_redis, tmp_path
):
    """Started as a peer, the loop would fetch its opening commands against an
    empty map and pace every host at the fallback — safe only because the
    fallback is supposed to be the stricter number.

    Not ``_stopped()``: since CR #13 the replay honours the stop event, so a
    pre-set one correctly skips it. The stubbed consume loop returning is what
    ends the run here instead.
    """
    monkeypatch.setenv("REPLICATOR_BLOB_DIR", str(tmp_path / "blobs"))
    monkeypatch.setattr("src.worker.main.Redis.from_url", lambda *a, **kw: fake_redis)
    await fake_redis.xadd(
        streams.CONTENT_FETCH_POLICY,
        to_wire(
            FetchPolicyState(
                occurred_at=now(), host="slow.test", min_interval_seconds=30.0, generation=1
            )
        ),
    )
    seen = {}

    async def recording_run_loop(**kwargs):
        seen["at_loop_start"] = policies["map"].interval_for("slow.test")

    real_map = src.worker.main.FetchPolicyMap
    policies = {}

    def recording_map(default):
        policies["map"] = real_map(default)
        return policies["map"]

    monkeypatch.setattr("src.worker.main.FetchPolicyMap", recording_map)
    monkeypatch.setattr("src.worker.main.run_loop", recording_run_loop)

    await run(asyncio.Event())

    assert seen["at_loop_start"] == 30.0


async def test_a_failing_consume_loop_stops_the_sweeper_and_propagates(
    monkeypatch, fake_redis, tmp_path
):
    """The loop re-raises so the unit restarts; a surviving task would hang that exit."""
    monkeypatch.setenv("REPLICATOR_BLOB_DIR", str(tmp_path / "blobs"))
    monkeypatch.setattr("src.worker.main.Redis.from_url", lambda *a, **kw: fake_redis)
    returned = []

    async def failing_run_loop(**kwargs):
        raise RuntimeError("broker is gone")

    async def recording_run_sweeper(**kwargs):
        try:
            await kwargs["stop"].wait()
        finally:
            returned.append(True)

    monkeypatch.setattr("src.worker.main.run_loop", failing_run_loop)
    monkeypatch.setattr("src.worker.main.run_sweeper", recording_run_sweeper)

    async with asyncio.timeout(5):
        with pytest.raises(RuntimeError, match="broker is gone"):
            await run(asyncio.Event())

    assert returned == [True]


async def test_a_failing_sweeper_does_not_go_unnoticed(monkeypatch, fake_redis, tmp_path):
    """``run_sweeper`` absorbs a failed sweep; anything escaping it is a bug.

    Letting that task die quietly would leave the worker consuming normally with
    retention silently switched off — the exact state this issue exists to end.
    """
    monkeypatch.setenv("REPLICATOR_BLOB_DIR", str(tmp_path / "blobs"))
    monkeypatch.setattr("src.worker.main.Redis.from_url", lambda *a, **kw: fake_redis)

    async def failing_run_sweeper(**kwargs):
        raise RuntimeError("sweeper bug")

    monkeypatch.setattr("src.worker.main.run_sweeper", failing_run_sweeper)

    async with asyncio.timeout(5):
        with pytest.raises(RuntimeError, match="sweeper bug"):
            await run(asyncio.Event())


async def test_cancelling_the_worker_does_not_strand_its_tasks(monkeypatch, fake_redis, tmp_path):
    """A cancel that skips the wind-down leaves "Task was destroyed" at exit.

    By then the cancellation that caused it is long gone, so the tasks are
    cancelled and awaited on the way out rather than dropped.
    """
    monkeypatch.setenv("REPLICATOR_BLOB_DIR", str(tmp_path / "blobs"))
    monkeypatch.setattr("src.worker.main.Redis.from_url", lambda *a, **kw: fake_redis)
    started = asyncio.Event()
    finished = []

    async def recording_run_sweeper(**kwargs):
        started.set()
        try:
            await asyncio.Event().wait()  # never set: only cancellation ends this
        except asyncio.CancelledError:
            finished.append(True)
            raise

    monkeypatch.setattr("src.worker.main.run_sweeper", recording_run_sweeper)
    task = asyncio.create_task(run(asyncio.Event()))
    await asyncio.wait_for(started.wait(), 5)

    task.cancel()

    with pytest.raises(asyncio.CancelledError):
        await task
    assert finished == [True]


async def test_a_sweeper_failing_during_shutdown_is_still_reported(
    monkeypatch, fake_redis, tmp_path, capsys
):
    """The first exit explains the shutdown; the survivors' failures must not vanish.

    ``test_a_failing_sweeper_does_not_go_unnoticed`` covers the sweeper losing
    the race to fail. Losing it the other way — SIGTERM arrives, the loop returns
    cleanly, and the sweeper then raises on its way out — used to be swallowed
    whole by ``return_exceptions=True``.
    """
    monkeypatch.setenv("REPLICATOR_BLOB_DIR", str(tmp_path / "blobs"))
    monkeypatch.setattr("src.worker.main.Redis.from_url", lambda *a, **kw: fake_redis)

    async def failing_on_the_way_out(**kwargs):
        await kwargs["stop"].wait()
        # Outlives the consume loop's own return, which is what puts this task
        # in `pending` rather than in the batch `asyncio.wait` returns.
        await asyncio.sleep(0.01)
        raise RuntimeError("sweeper bug during shutdown")

    monkeypatch.setattr("src.worker.main.run_sweeper", failing_on_the_way_out)
    configure_logging(logging.INFO)

    await run(_stopped())

    logged = [json.loads(line) for line in capsys.readouterr().out.splitlines() if line.strip()]
    errors = [record for record in logged if record["level"] == "ERROR"]
    assert any("sweeper bug during shutdown" in record["error"] for record in errors)


async def test_the_sweeper_is_given_an_absolute_root(monkeypatch, fake_redis, tmp_path):
    """The store resolves its root at construction; the sweep has no such guard.

    Handed the raw setting — which defaults to the relative ``blobs`` — a chdir
    would leave the two working on different directories, one writing where the
    other is not reaping.
    """
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("REPLICATOR_BLOB_DIR", "blobs")
    monkeypatch.setattr("src.worker.main.Redis.from_url", lambda *a, **kw: fake_redis)
    roots = []

    async def recording_run_sweeper(**kwargs):
        roots.append(kwargs["roots"][0])

    monkeypatch.setattr("src.worker.main.run_sweeper", recording_run_sweeper)

    await run(_stopped())

    assert roots == [tmp_path.resolve() / "blobs"]


async def test_every_task_failure_is_reported_even_when_they_land_together(
    monkeypatch, fake_redis, tmp_path, capsys
):
    """Both tasks can finish in one pass, and then neither is a "survivor".

    ``asyncio.wait`` returns every task that completed, not just the first, so a
    simultaneous pair leaves nothing pending — and the loser's failure had no
    path to the journal at all. Only one of the two can be raised; the other has
    to be logged or it is gone.

    Which one is raised is decided by argument order, not by timing: the consume
    loop is passed first and wins the tie. That is why this asserts on the loop's
    message rather than either — see ``_run_until_first_exit``.
    """
    monkeypatch.setenv("REPLICATOR_BLOB_DIR", str(tmp_path / "blobs"))
    monkeypatch.setattr("src.worker.main.Redis.from_url", lambda *a, **kw: fake_redis)

    async def failing_run_loop(**kwargs):
        raise RuntimeError("loop failed")

    async def failing_run_sweeper(**kwargs):
        raise RuntimeError("sweeper failed")

    monkeypatch.setattr("src.worker.main.run_loop", failing_run_loop)
    monkeypatch.setattr("src.worker.main.run_sweeper", failing_run_sweeper)
    configure_logging(logging.INFO)

    with pytest.raises(RuntimeError, match="loop failed"):
        await run(asyncio.Event())

    logged = [json.loads(line) for line in capsys.readouterr().out.splitlines() if line.strip()]
    assert any("sweeper failed" in record.get("error", "") for record in logged)


async def test_a_failure_racing_an_external_cancel_is_reported(
    monkeypatch, fake_redis, tmp_path, capsys
):
    """The cancel path discarded its gather too — the same silence, another door."""
    monkeypatch.setenv("REPLICATOR_BLOB_DIR", str(tmp_path / "blobs"))
    monkeypatch.setattr("src.worker.main.Redis.from_url", lambda *a, **kw: fake_redis)
    started = asyncio.Event()

    async def failing_when_cancelled(**kwargs):
        started.set()
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            raise RuntimeError("sweeper failed on the way down") from None

    monkeypatch.setattr("src.worker.main.run_sweeper", failing_when_cancelled)
    configure_logging(logging.INFO)
    task = asyncio.create_task(run(asyncio.Event()))
    await asyncio.wait_for(started.wait(), 5)

    task.cancel()

    with pytest.raises(asyncio.CancelledError):
        await task
    logged = [json.loads(line) for line in capsys.readouterr().out.splitlines() if line.strip()]
    assert any("sweeper failed on the way down" in record.get("error", "") for record in logged)


def test_a_cancelled_task_is_not_reported_as_a_shutdown_failure(caplog):
    """Cancellation is shutdown working, not failing; only real errors are news.

    The one test here that calls a private function rather than driving ``run()``.
    Reaching this branch from outside means getting a task cancelled *and* having
    its CancelledError survive to the gather, which the wind-down path exists to
    prevent — so the observable route would be a fixture elaborate enough to test
    itself rather than the branch.
    """
    with caplog.at_level("ERROR", logger="src.worker.main"):
        src.worker.main._log_shutdown_failures(
            [None, asyncio.CancelledError(), RuntimeError("a real one")]
        )

    (record,) = caplog.records
    assert "a real one" in record.error


async def test_an_unusable_relative_blob_dir_is_named_absolutely(
    monkeypatch, fake_redis, tmp_path, capsys
):
    """REPLICATOR_BLOB_DIR defaults to the relative ``blobs``.

    This one line is all an operator gets for a boot-blocking misconfiguration —
    it exists because an uncaught OSError would reach the journal as an
    unparseable traceback — so it has to say which directory.
    """
    monkeypatch.chdir(tmp_path)
    (tmp_path / "blobs").write_bytes(b"")  # a file where the directory belongs
    monkeypatch.setenv("REPLICATOR_BLOB_DIR", "blobs")
    monkeypatch.setattr("src.worker.main.Redis.from_url", lambda *a, **kw: fake_redis)

    root = logging.getLogger()
    saved_handlers, saved_level = root.handlers[:], root.level
    try:
        with pytest.raises(OSError):
            await run(_stopped())
        record = json.loads(
            next(
                ln
                for ln in capsys.readouterr().out.splitlines()
                if "blob directory is not usable" in ln
            )
        )
        assert record["blob_dir"] == str(tmp_path.resolve() / "blobs")
    finally:
        root.handlers, root.level = saved_handlers, saved_level


# --------------------------------------------------------------------------
# Backend selection (#7)
# --------------------------------------------------------------------------


def _gcs_env(monkeypatch, bucket="a-temp-bucket"):
    monkeypatch.setenv("REPLICATOR_BLOB_BACKEND", "gcs")
    monkeypatch.setenv("REPLICATOR_BLOB_BUCKET", bucket)
    get_settings.cache_clear()


async def test_the_local_backend_is_what_a_bare_environment_gets(monkeypatch, fake_redis, tmp_path):
    """The compiled-in default, asserted at the wiring rather than in Settings.

    `tests/core/test_config.py` fixes that the *setting* defaults to `local`. This
    fixes that the worker built from it actually announces `file://` — the two
    can come apart in exactly one commit, and the symptom of them coming apart is
    a fetch storm in another repo (CannObserv/watcher#275).
    """
    monkeypatch.delenv("REPLICATOR_BLOB_BACKEND", raising=False)
    monkeypatch.setenv("REPLICATOR_BLOB_DIR", str(tmp_path / "blobs"))
    monkeypatch.setattr("src.worker.main.Redis.from_url", lambda *a, **kw: fake_redis)
    get_settings.cache_clear()
    built = []
    monkeypatch.setattr(
        "src.worker.main.SweepSafeLocalBlobStore",
        lambda root, **options: built.append(root) or SweepSafeLocalBlobStore(root, **options),
    )

    await run(_stopped())

    # The raw store first; the captures root's store is built under any local
    # host (#189) and is `test_main_captures_store.py`'s.
    assert built == [(tmp_path / "blobs").resolve(), (tmp_path / "blobs").resolve() / "captures"]


async def test_the_local_backend_restarts_the_retention_clock_on_a_re_store(
    monkeypatch, fake_redis, tmp_path
):
    """The sweep reaps on "since last referenced", so a re-store must move mtime.

    Behaviour rather than a constructor kwarg, because on this backend it can be:
    the lifted store's `touch_on_rereference` defaults to **off** (#114), and a
    worker built without it would announce a fresh `blob_expires_at` for a file
    whose mtime is the *first* store's — the exact blob the sweep then reaps
    moments after it was announced.
    """
    monkeypatch.delenv("REPLICATOR_BLOB_BACKEND", raising=False)
    monkeypatch.setenv("REPLICATOR_BLOB_DIR", str(tmp_path / "blobs"))
    monkeypatch.setattr("src.worker.main.Redis.from_url", lambda *a, **kw: fake_redis)
    get_settings.cache_clear()
    built = []

    def as_built(root, **options):
        store = SweepSafeLocalBlobStore(root, **options)
        built.append(store)
        return store

    monkeypatch.setattr("src.worker.main.SweepSafeLocalBlobStore", as_built)

    await run(_stopped())

    # The fetch store; the captures root's is `test_main_captures_store.py`'s (#189).
    store = built[0]
    assert store.root == (tmp_path / "blobs").resolve()
    fingerprint = hashlib.sha256(b"bytes").hexdigest()
    path = tmp_path / "blobs" / fingerprint[0:2] / fingerprint[2:4] / f"{fingerprint}.bin"
    store.store(b"bytes", fingerprint, "text/plain")
    backdated = time.time() - 3600
    os.utime(path, (backdated, backdated))

    store.store(b"bytes", fingerprint, "text/plain")

    assert path.stat().st_mtime > backdated + 1800


def test_the_worker_builds_the_cluster_shared_store():
    """One implementation across the cluster (cannobserv#475, #114).

    Identity, not shape: two stores that merely agree today are two stores that
    can disagree in one commit, and the point of the lift is that Observo's
    permanent tier and this temp tier derive every key from one module.

    The local one is a subclass since #159, and only ever around the two writes
    and the retry they share: the shared store's own write, never a second layout.
    """
    import co_core_sync.drivers.blobstore as shared
    from co_core.pure.util.blobstore import BlobStore

    import src.worker.handler
    import src.worker.replicate

    assert src.worker.main.SweepSafeLocalBlobStore.__mro__[1] is shared.LocalBlobStore
    overridden = {name for name in vars(SweepSafeLocalBlobStore) if not name.startswith("__")}
    assert overridden == {"store", "store_file", "_once_more"}
    assert src.worker.main.GcsBlobStore is shared.GcsBlobStore
    assert src.worker.handler.BlobStore is BlobStore
    assert src.worker.replicate.BlobStore is BlobStore


async def test_the_gcs_backend_builds_an_object_store(monkeypatch, fake_redis, tmp_path):
    _gcs_env(monkeypatch)
    monkeypatch.setattr("src.worker.main.Redis.from_url", lambda *a, **kw: fake_redis)
    built = []

    def fake_store(bucket, *, prefix, timeout_seconds=None, client=None, **options):
        built.append((bucket, prefix, timeout_seconds, options))
        return object()

    monkeypatch.setattr("src.worker.main.GcsBlobStore", fake_store)
    monkeypatch.setattr("src.worker.main.preflight_object_store", lambda store, settings: None)

    await run(_stopped())

    # The timeout is threaded from settings rather than left to the store's own
    # default (CR #8): it lands in the unit's shutdown budget, so the number the
    # operator configures has to be the number that runs.
    #
    # `touch_on_rereference=True` is pinned because it is **not the lifted
    # store's default** (#114, cannobserv#475): off, the store stamps no
    # `customTime` at create either, so the bucket's `daysSinceCustomTime` rule
    # never matches and the temp bucket empties only through its cost backstop.
    # Every store would succeed and nothing would say so.
    assert built == [
        (
            "a-temp-bucket",
            "blobs",
            get_settings().blob_timeout_seconds,
            {"touch_on_rereference": True},
        )
    ]


async def test_the_gcs_backend_does_not_create_a_blob_directory(monkeypatch, fake_redis, tmp_path):
    """Nothing local is involved, so nothing local should be provisioned.

    A directory created anyway would be harmless and misleading — an operator
    reading `/var/lib/replicator/blobs` on a host storing to a bucket would find
    an empty tree that looks like a broken store rather than an unused one.
    """
    _gcs_env(monkeypatch)
    blob_dir = tmp_path / "unwanted"
    monkeypatch.setenv("REPLICATOR_BLOB_DIR", str(blob_dir))
    get_settings.cache_clear()
    monkeypatch.setattr("src.worker.main.Redis.from_url", lambda *a, **kw: fake_redis)
    monkeypatch.setattr("src.worker.main.GcsBlobStore", lambda *a, **kw: object())
    monkeypatch.setattr("src.worker.main.preflight_object_store", lambda store, settings: None)

    await run(_stopped())

    assert not blob_dir.exists()


async def test_the_gcs_backend_runs_no_sweeper(monkeypatch, fake_redis, tmp_path):
    """Retention moves to the bucket's lifecycle rule, so this process stops reaping.

    Not an optimisation. A sweep over a bucket would have to LIST every object
    every cycle — O(n) Class A operations, forever — to re-derive a number the
    lifecycle rule already acts on. And it would be reaping objects on a clock
    this worker no longer owns, which is precisely the divergence the local
    sweep's "one resolved root" comment exists to prevent, one layer up.
    """
    _gcs_env(monkeypatch)
    monkeypatch.setattr("src.worker.main.Redis.from_url", lambda *a, **kw: fake_redis)
    monkeypatch.setattr("src.worker.main.GcsBlobStore", lambda *a, **kw: object())
    monkeypatch.setattr("src.worker.main.preflight_object_store", lambda store, settings: None)
    swept = []
    monkeypatch.setattr(
        "src.worker.retention.sweep",
        lambda root, **kwargs: swept.append(root) or SweepResult(),
    )

    await run(_stopped())

    assert swept == []


async def test_the_gcs_backend_says_the_ceiling_is_unenforced(
    monkeypatch, fake_redis, tmp_path, capsys
):
    """A safety property is being given up, so it is said out loud at boot.

    `blob_max_total_bytes` bounds a shared disk, and a bucket is not one. Nothing
    replaces it on this backend — the per-blob `REPLICATOR_MAX_BLOB_BYTES` cap
    still holds and cost is watched by a budget alert, neither of which this
    process can enforce. An operator who reads the ceiling in the environment
    and assumes it applies is the failure this line exists to prevent.
    """
    _gcs_env(monkeypatch)
    monkeypatch.setattr("src.worker.main.Redis.from_url", lambda *a, **kw: fake_redis)
    monkeypatch.setattr("src.worker.main.GcsBlobStore", lambda *a, **kw: object())
    monkeypatch.setattr("src.worker.main.preflight_object_store", lambda store, settings: None)

    await run(_stopped())

    lines = [json.loads(line) for line in capsys.readouterr().out.splitlines() if line.strip()]
    stated = [line for line in lines if "REPLICATOR_BLOB_MAX_TOTAL_BYTES" in json.dumps(line)]
    assert stated, "the boot log must say the ceiling is not enforced on this backend"
    # Named by its variable rather than described, because the operator who needs
    # this line is the one reading that variable in `/etc/replicator/.env` and
    # concluding the disk-shaped protection it provides is still in force.
    assert "not enforced" in json.dumps(stated[0])


async def test_a_failing_preflight_stops_the_boot(monkeypatch, fake_redis, tmp_path):
    """The object-store twin of "blob directory is not usable".

    Same argument, same place in the sequence: a store that cannot be reached is
    a misconfiguration whose only other symptom is in another repo, so it fails
    at boot rather than at the first command. `warn_if_unreachable` could only
    warn because a single-user deployment legitimately has unreadable blobs;
    a bucket this worker cannot write to has no legitimate reading.
    """
    _gcs_env(monkeypatch)
    monkeypatch.setattr("src.worker.main.Redis.from_url", lambda *a, **kw: fake_redis)
    monkeypatch.setattr("src.worker.main.GcsBlobStore", lambda *a, **kw: object())

    def refuse(store, settings):
        raise OSError("no such bucket")

    monkeypatch.setattr("src.worker.main.preflight_object_store", refuse)

    with pytest.raises(OSError, match="no such bucket"):
        await run(_stopped())


async def test_the_local_backend_still_checks_traversal(monkeypatch, fake_redis, tmp_path):
    """`warn_if_unreachable` is not deleted — it is scoped to the backend it is about.

    Its question ("can another service traverse to these bytes") has no meaning
    against a bucket, where reachability is an IAM grant this process cannot
    inspect. Running it anyway would put a warning about directory modes in the
    journal of a worker that writes no directories.
    """
    monkeypatch.delenv("REPLICATOR_BLOB_BACKEND", raising=False)
    monkeypatch.setenv("REPLICATOR_BLOB_DIR", str(tmp_path / "blobs"))
    get_settings.cache_clear()
    monkeypatch.setattr("src.worker.main.Redis.from_url", lambda *a, **kw: fake_redis)
    checked = []
    monkeypatch.setattr("src.worker.main.warn_if_unreachable", lambda d: checked.append(d))

    await run(_stopped())

    assert checked == [(tmp_path / "blobs").resolve()]


async def test_the_gcs_backend_does_not_check_traversal(monkeypatch, fake_redis, tmp_path):
    _gcs_env(monkeypatch)
    monkeypatch.setattr("src.worker.main.Redis.from_url", lambda *a, **kw: fake_redis)
    monkeypatch.setattr("src.worker.main.GcsBlobStore", lambda *a, **kw: object())
    monkeypatch.setattr("src.worker.main.preflight_object_store", lambda store, settings: None)
    checked = []
    monkeypatch.setattr("src.worker.main.warn_if_unreachable", lambda d: checked.append(d))

    await run(_stopped())

    assert checked == []


async def test_a_preflight_failure_names_the_bucket_in_the_journal(
    monkeypatch, fake_redis, tmp_path, capsys
):
    """The object-store twin of "blob directory is not usable", including its shape.

    Logged structurally before re-raising, for the reason the local branch does
    it: an uncaught exception puts the one line that matters into the journal as
    a bare traceback, unparseable by a pipeline expecting JSON, right before the
    unit flaps to its restart limit. The bucket is named because "not usable" is
    not an actionable line on a host that configures two of them.
    """
    _gcs_env(monkeypatch, bucket="a-temp-bucket")
    monkeypatch.setattr("src.worker.main.Redis.from_url", lambda *a, **kw: fake_redis)

    class Refusing:
        def preflight(self):
            raise OSError("no such bucket")

    monkeypatch.setattr("src.worker.main.GcsBlobStore", lambda *a, **kw: Refusing())

    with pytest.raises(OSError, match="no such bucket"):
        await run(_stopped())

    lines = [json.loads(line) for line in capsys.readouterr().out.splitlines() if line.strip()]
    named = [line for line in lines if "a-temp-bucket" in json.dumps(line)]
    assert named, "the boot failure must name the bucket it could not reach"
    assert any("not usable" in line.get("message", "") for line in named)


async def test_the_gcs_backend_hands_the_byte_path_no_ceiling(monkeypatch, fake_redis, tmp_path):
    """The boot log's claim, made true in the wiring rather than only in the journal.

    Saying "not enforced" while still passing the number would be the worse of
    the two failures: `BlobUsage` only ever falls when a sweep re-measures it,
    and there is no sweep here, so the estimate would climb to the ceiling and
    stay there — every fetch refused transiently, every command parked in the
    PEL waiting on a sweep that will never run.
    """
    _gcs_env(monkeypatch)
    monkeypatch.setattr("src.worker.main.Redis.from_url", lambda *a, **kw: fake_redis)
    monkeypatch.setattr("src.worker.main.GcsBlobStore", lambda *a, **kw: object())
    monkeypatch.setattr("src.worker.main.preflight_object_store", lambda store, settings: None)
    seen = {}
    real = src.worker.main.build_handler

    def recording(**kwargs):
        seen.update(kwargs)
        return real(**kwargs)

    monkeypatch.setattr("src.worker.main.build_handler", recording)

    await run(_stopped())

    assert seen["ceiling_bytes"] is None


async def test_the_local_backend_still_hands_over_its_ceiling(monkeypatch, fake_redis, tmp_path):
    monkeypatch.delenv("REPLICATOR_BLOB_BACKEND", raising=False)
    monkeypatch.setenv("REPLICATOR_BLOB_DIR", str(tmp_path / "blobs"))
    monkeypatch.setenv("REPLICATOR_BLOB_MAX_TOTAL_BYTES", "4096")
    get_settings.cache_clear()
    monkeypatch.setattr("src.worker.main.Redis.from_url", lambda *a, **kw: fake_redis)
    seen = {}
    real = src.worker.main.build_handler

    def recording(**kwargs):
        seen.update(kwargs)
        return real(**kwargs)

    monkeypatch.setattr("src.worker.main.build_handler", recording)

    await run(_stopped())

    assert seen["ceiling_bytes"] == 4096


async def test_the_gcs_boot_log_states_the_horizon_it_will_publish(
    monkeypatch, fake_redis, tmp_path, capsys
):
    """CR #11: the two halves of the TTL are configured in different places.

    `REPLICATOR_BLOB_TTL_SECONDS` sets what every `blob_available` announces; the
    bucket lifecycle rule sets what is actually reaped, and nothing keeps them in
    step. A rule shorter than the published horizon is the one way
    `blob_expires_at` can be wrong in the unsafe direction — a consumer holding a
    `blob_uri` the bucket has already deleted. Logging the number at boot does
    not enforce the pairing, but it puts both halves within reach of one grep.
    """
    _gcs_env(monkeypatch)
    monkeypatch.setenv("REPLICATOR_BLOB_TTL_SECONDS", "604800")
    get_settings.cache_clear()
    monkeypatch.setattr("src.worker.main.Redis.from_url", lambda *a, **kw: fake_redis)
    monkeypatch.setattr("src.worker.main.GcsBlobStore", lambda *a, **kw: object())
    monkeypatch.setattr("src.worker.main.preflight_object_store", lambda store, settings: None)

    await run(_stopped())

    lines = [json.loads(line) for line in capsys.readouterr().out.splitlines() if line.strip()]
    stated = [line for line in lines if line.get("message") == "storing blobs in an object store"]
    assert stated, "the object-store boot line is missing"
    assert stated[0]["blob_ttl_seconds"] == 604800.0
    assert "daysSinceCustomTime" in json.dumps(stated[0])


def test_the_worker_builds_its_fetch_client_behind_the_destination_guard(monkeypatch):
    """The guard is only a guard if the worker's own client is the guarded one.

    ``AsyncFetchDriver()`` with no argument builds a bare ``httpx.AsyncClient``,
    and a guard nobody composes in is a module with passing tests and no effect
    (#95). This asserts the seam rather than the behaviour: the behaviour is
    ``tests/worker/test_egress.py``'s.
    """
    monkeypatch.delenv("REPLICATOR_BLOCKED_DESTINATIONS", raising=False)

    client = build_fetch_client(Settings())

    # ``_transport`` is private, and deliberately reached for anyway (#95 CR 8):
    # httpx exposes no public accessor, and the alternative — asserting through
    # a request — is what ``test_egress.py`` covers end to end. An httpx upgrade
    # that renames it fails here loudly, which is the right failure: it means
    # nothing is checking that the worker's client is the guarded one.
    assert isinstance(client, httpx.AsyncClient)
    assert isinstance(client._transport._inner, GuardedTransport)
    assert client.follow_redirects is True, (
        "redirects stay on — the guard checks each hop rather than refusing the feature"
    )


def test_the_worker_scopes_every_hop_to_its_command_outermost(monkeypatch):
    """#216: the scope transport wraps the guard, and the client's own jar never stores.

    Outermost so a credential out of scope is refused before a DNS lookup (operator
    call 5). The never-storing jar is what makes cookies per command (call 1A): the
    scope's cookies are then the only ones a hop carries.
    """
    monkeypatch.delenv("REPLICATOR_BLOCKED_DESTINATIONS", raising=False)

    client = build_fetch_client(Settings())

    assert isinstance(client._transport, CommandScopeTransport)
    assert isinstance(client._transport._inner, GuardedTransport)
    client.cookies.extract_cookies(
        httpx.Response(
            200,
            headers={"set-cookie": "sid=abc; Path=/"},
            request=httpx.Request("GET", "https://a.example/"),
        )
    )
    assert len(client.cookies.jar) == 0


def test_the_operators_ranges_reach_the_worker_guard(monkeypatch):
    """A configured table is the one the worker enforces, not just the one it parses."""
    monkeypatch.setenv("REPLICATOR_BLOCKED_DESTINATIONS", "10.0.0.0/8")

    client = build_fetch_client(Settings())

    assert [str(net) for net in client._transport._inner._guard._blocked] == ["10.0.0.0/8"]


def test_the_worker_guard_resolves_under_the_budgeted_cap(monkeypatch):
    """The resolve cap the deploy tests reason about is the one the worker runs with (#100 CR 9).

    ``tests/test_deploy.py`` added ``RESOLVE_TIMEOUT_SECONDS`` to the
    ``TimeoutStopSec`` sum until #104 folded it into the whole-fetch deadline, and
    still asserts it fits inside that deadline. A ``resolve_timeout=`` passed in
    ``build_fetch_client`` would change the real cap with that test still green,
    reasoning about a number the worker does not use.
    """
    monkeypatch.delenv("REPLICATOR_BLOCKED_DESTINATIONS", raising=False)

    client = build_fetch_client(Settings())

    assert client._transport._inner._guard._resolve_timeout == RESOLVE_TIMEOUT_SECONDS


def test_the_worker_stops_reading_a_body_at_the_blob_ceiling(monkeypatch):
    """#104: the ceiling the handler keeps to is the one the worker's client reads to.

    Inside the guard, so a destination is refused before a byte of anything is
    counted. The same ``_transport`` reach as the guard's own test, for its reason.
    """
    monkeypatch.setenv("REPLICATOR_MAX_BLOB_BYTES", "4096")

    client = build_fetch_client(Settings())

    guard = client._transport._inner
    assert isinstance(guard, GuardedTransport)
    inner = guard._inner
    assert isinstance(inner, BodyCeilingTransport)
    assert inner._max_bytes == 4096


def test_a_malformed_range_stops_the_worker_at_boot(monkeypatch):
    """A typo is a worker that will not start, not a guard holding fewer ranges.

    Parsed here rather than at settings construction so the deny set has one
    home; the cost of that choice is that this must be checked at boot, which is
    what this test pins.
    """
    monkeypatch.setenv("REPLICATOR_BLOCKED_DESTINATIONS", "10.0.0.0/8, not-a-range")

    with pytest.raises(ValueError, match="not-a-range"):
        build_fetch_client(Settings())


# The permanent store (#114, plan step 5): host configuration, like the temp
# store, and a second source the replicate handler may read from.


def _permanent_env(monkeypatch, tmp_path, bucket="a-permanent-bucket"):
    monkeypatch.setenv("REPLICATOR_BLOB_DIR", str(tmp_path / "blobs"))
    monkeypatch.setenv("REPLICATOR_PERMANENT_BUCKET", bucket)
    get_settings.cache_clear()


def _capture_handler(monkeypatch) -> dict:
    captured: dict = {}
    real = src.worker.main.build_replicate_handler

    def capture(**kwargs):
        captured.update(kwargs)
        return real(**kwargs)

    monkeypatch.setattr("src.worker.main.build_replicate_handler", capture)
    return captured


async def test_a_permanent_bucket_becomes_a_replicate_source(monkeypatch, fake_redis, tmp_path):
    """Built beside the temp store, with **touch off** — the shared store's default,
    and the only safe one here: the permanent writer holds no `update`, and a
    permanent object has no retention clock to move. Preflighted like the temp
    bucket, so a misspelled name fails the boot rather than every publication."""
    _permanent_env(monkeypatch, tmp_path)
    monkeypatch.setattr("src.worker.main.Redis.from_url", lambda *a, **kw: fake_redis)
    built, preflighted = [], []

    class FakeStore:
        def __init__(self, bucket, **options):
            built.append((bucket, options))

        def preflight(self):
            preflighted.append(True)

    monkeypatch.setattr("src.worker.main.GcsBlobStore", FakeStore)
    captured = _capture_handler(monkeypatch)

    await run(_stopped())

    assert built == [
        ("a-permanent-bucket", {"timeout_seconds": get_settings().blob_timeout_seconds})
    ]
    assert preflighted == [True]
    (permanent,) = captured["permanent_stores"]
    assert isinstance(permanent, FakeStore)


async def test_no_permanent_bucket_means_no_second_source(monkeypatch, fake_redis, tmp_path):
    monkeypatch.setenv("REPLICATOR_BLOB_DIR", str(tmp_path / "blobs"))
    monkeypatch.delenv("REPLICATOR_PERMANENT_BUCKET", raising=False)
    get_settings.cache_clear()
    monkeypatch.setattr("src.worker.main.Redis.from_url", lambda *a, **kw: fake_redis)
    captured = _capture_handler(monkeypatch)

    await run(_stopped())

    assert captured["permanent_stores"] == ()


async def test_an_unreachable_permanent_bucket_fails_the_boot_and_names_it(
    monkeypatch, fake_redis, tmp_path, capsys
):
    """The temp bucket's rule (#7), for the same reason: storing to or reading from
    an absent bucket is never what an operator meant."""
    _permanent_env(monkeypatch, tmp_path)
    monkeypatch.setattr("src.worker.main.Redis.from_url", lambda *a, **kw: fake_redis)

    class Refusing:
        def __init__(self, *a, **kw):
            pass

        def preflight(self):
            raise OSError("no such bucket")

    monkeypatch.setattr("src.worker.main.GcsBlobStore", Refusing)

    with pytest.raises(OSError, match="no such bucket"):
        await run(_stopped())

    lines = [json.loads(line) for line in capsys.readouterr().out.splitlines() if line.strip()]
    named = [line for line in lines if "a-permanent-bucket" in json.dumps(line)]
    assert any("permanent blob bucket is not usable" in line.get("message", "") for line in named)


async def _ready_record(monkeypatch, fake_redis, tmp_path, capsys) -> tuple[dict, list[dict]]:
    monkeypatch.setenv("REPLICATOR_BLOB_DIR", str(tmp_path / "blobs"))
    monkeypatch.setattr("src.worker.main.Redis.from_url", lambda *a, **kw: fake_redis)
    stop = _ended_by_the_loop(monkeypatch)
    root = logging.getLogger()
    saved_handlers, saved_level = root.handlers[:], root.level
    try:
        await run(stop)
        lines = [
            json.loads(ln) for ln in capsys.readouterr().out.splitlines() if ln.startswith("{")
        ]
    finally:
        root.handlers, root.level = saved_handlers, saved_level
    return next(r for r in lines if r.get("message") == "worker ready"), lines


async def test_boot_reclaims_the_units_reservation_on_the_worker_leaf(
    monkeypatch, fake_redis, tmp_path, capsys
):
    """#138: delegation moves the worker into <unit>/worker, out of MemoryLow='s reach."""
    monkeypatch.setattr("src.worker.main.claim_worker_memory_low", lambda: 134217728)

    record, _ = await _ready_record(monkeypatch, fake_redis, tmp_path, capsys)

    assert record["worker_memory_low"] == 134217728


async def test_an_undelegated_worker_says_so_at_ready(monkeypatch, fake_redis, tmp_path, capsys):
    monkeypatch.setattr("src.worker.main.claim_worker_memory_low", lambda: None)

    record, _ = await _ready_record(monkeypatch, fake_redis, tmp_path, capsys)

    assert record["worker_memory_low"] == "not delegated"


async def test_a_failed_reservation_claim_is_loud_and_not_fatal(
    monkeypatch, fake_redis, tmp_path, capsys
):
    """Losing the reservation costs protection, not the bus: boot carries on, at ERROR."""

    def refuse():
        raise PermissionError(13, "Permission denied", "/sys/fs/cgroup/x/worker/memory.low")

    monkeypatch.setattr("src.worker.main.claim_worker_memory_low", refuse)

    record, lines = await _ready_record(monkeypatch, fake_redis, tmp_path, capsys)

    assert record["worker_memory_low"] == "claim failed"
    errors = [r for r in lines if r.get("level") == "ERROR"]
    assert any("memory.low" in r["message"] for r in errors), errors


async def test_the_boot_reads_the_fetch_credential_table(monkeypatch, fake_redis, tmp_path, capsys):
    """#216: the table is read at boot and its line names references, never values."""
    value = "planted-boot-value-7d1e"
    value_file = tmp_path / "fetch-wa-leg-api"
    value_file.write_text(value + "\n")
    table = tmp_path / "fetch-credentials.json"
    table.write_text(
        json.dumps(
            {
                "fetch-wa-leg-api": {
                    "header": "X-Api-Key",
                    "hosts": ["api.leg.wa.gov"],
                    "value_file": str(value_file),
                }
            }
        )
    )
    monkeypatch.setenv("REPLICATOR_BLOB_DIR", str(tmp_path / "blobs"))
    monkeypatch.setenv("REPLICATOR_FETCH_CREDENTIALS_FILE", str(table))
    monkeypatch.setattr("src.worker.main.Redis.from_url", lambda *a, **kw: fake_redis)
    seen = {}
    real_build_handler = src.worker.main.build_handler

    def recording_build_handler(**kwargs):
        seen["credentials"] = kwargs.get("credentials")
        return real_build_handler(**kwargs)

    monkeypatch.setattr("src.worker.main.build_handler", recording_build_handler)

    await run(_stopped())

    # The table the boot read is the one the fetch handler resolves against.
    assert seen["credentials"].provisioned == ("fetch-wa-leg-api",)
    out = capsys.readouterr().out
    lines = [json.loads(line) for line in out.splitlines() if line.strip()]
    [loaded] = [line for line in lines if line.get("message") == "fetch credentials loaded"]
    assert list(loaded["provisioned"]) == ["fetch-wa-leg-api"]
    assert value not in out


def _innermost_ssl_context(client: httpx.AsyncClient):
    """The ``SSLContext`` the worker's real transport handshakes with (#298).

    Through the private chain for #95 CR 8's reason: no public accessor exists,
    and a context nobody composes in is a bundle with passing tests and no effect.
    """
    transport = client._transport
    while hasattr(transport, "_inner"):
        transport = transport._inner
    assert isinstance(transport, httpx.AsyncHTTPTransport)
    return transport._pool._ssl_context


def test_the_fetch_client_handshakes_with_the_context_it_is_given(monkeypatch):
    monkeypatch.delenv("REPLICATOR_BLOCKED_DESTINATIONS", raising=False)
    context = ssl.create_default_context()

    client = build_fetch_client(Settings(), verify=context)

    assert _innermost_ssl_context(client) is context


async def test_run_fetches_with_the_shared_verify_context(monkeypatch, fake_redis, tmp_path):
    """certifi plus the Mozilla intermediates, once per process, shared with the completer."""
    monkeypatch.setenv("REPLICATOR_BLOB_DIR", str(tmp_path / "blobs"))
    monkeypatch.setattr("src.worker.main.Redis.from_url", lambda *a, **kw: fake_redis)
    contexts = []

    class RecordingDriver:
        def __init__(self, client):
            contexts.append(_innermost_ssl_context(client))

        async def execute(self, effect):
            raise AssertionError("no fetch expected in this test")

        async def aclose(self):
            pass

    monkeypatch.setattr("src.worker.main.AsyncFetchDriver", RecordingDriver)

    await run(_stopped())

    assert contexts == [verify_context()]
    assert verify_context().cert_store_stats()["x509_ca"] > 1500


async def test_run_hands_the_byte_path_a_completer_on_the_same_context(
    monkeypatch, fake_redis, tmp_path
):
    """A certificate the completer learns is only useful in the context the fetch uses."""
    monkeypatch.setenv("REPLICATOR_BLOB_DIR", str(tmp_path / "blobs"))
    monkeypatch.setattr("src.worker.main.Redis.from_url", lambda *a, **kw: fake_redis)
    completers = []
    real = main_module.build_handler

    def recording(**kwargs):
        completers.append(kwargs.get("completer"))
        return real(**kwargs)

    monkeypatch.setattr("src.worker.main.build_handler", recording)

    await run(_stopped())

    (completer,) = completers
    assert isinstance(completer, ChainCompleter)
    assert completer._context is verify_context()
    assert completer._client.is_closed, "the completer's issuer client is ours to close"
