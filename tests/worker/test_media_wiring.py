"""Media's wiring (#362, #370, #371, #399): what boot decides, and what it builds.

Before the broker, ``prepare_media`` reaps the scratch and clamps the loop count to the
disk. After the shared pieces exist, ``build_media`` builds one handler for every slot
and registers each thing it opens on run()'s stack the moment it opens it.
"""

import asyncio
import contextlib
import logging
import os
import time
from types import SimpleNamespace

import httpx
import pytest

import src.worker.media_wiring
from src.core.config import get_settings
from src.storage.sweeper import BlobUsage
from src.worker.aliases import AliasTable
from src.worker.holds import HoldBook
from src.worker.loop import MEDIA_SPEC
from src.worker.media import STARTED_MARKER
from src.worker.media_wiring import (
    MediaAnalysisParts,
    MediaSlots,
    build_kept_writer,
    build_media,
    build_media_client,
    load_media_seed,
    media_consumer_names,
    media_consumers,
    media_loops_that_fit,
    prepare_media,
    prepare_media_scratch,
    scratch_reap_seconds,
)
from src.worker.pacing import HostPacer
from src.worker.wiring import Shared

GIB = 1024**3
TOPIC = "replicator.test.media"
# A day: far past the default bound (4 h + 4 h 10 m).
_LONG_AGO = 24 * 3600


def _aged(path, seconds_ago):
    stamp = time.time() - seconds_ago
    os.utime(path, (stamp, stamp))


@pytest.fixture
def media_env(monkeypatch, tmp_path):
    monkeypatch.setenv("REPLICATOR_MEDIA_ENABLED", "true")
    monkeypatch.setenv("REPLICATOR_PERMANENT_BUCKET", "co-gcs-example-permanent")
    monkeypatch.setenv("REPLICATOR_MEDIA_SCRATCH_DIR", str(tmp_path / "media"))
    monkeypatch.setenv("REPLICATOR_MEDIA_HOLDS_DIR", str(tmp_path / "holds"))
    get_settings.cache_clear()
    return get_settings()


class FakeStore:
    def uri_for(self, digest):
        return f"gs://co-gcs-example-permanent/blobs/{digest}.bin"

    def key_for(self, digest):
        return f"blobs/{digest}.bin"


def _shared(settings, fake_redis) -> Shared:
    return Shared(
        settings=settings,
        client=fake_redis,
        stop=asyncio.Event(),
        pacer=HostPacer(settings.min_host_interval_seconds),
        holds=HoldBook(settings.media_holds_dir),
        aliases=AliasTable(bindings={}),
        store=object(),
        permanent_stores=(FakeStore(),),
        usage=BlobUsage(),
        ceiling_bytes=None,
    )


def _parts(monkeypatch, *closers, kept_writer="a kept writer"):
    async def analysis(settings, permanent):
        return MediaAnalysisParts(copier=None, source_md5=None, closers=closers)

    async def kept(settings, stop):
        return kept_writer

    monkeypatch.setattr("src.worker.media_wiring.build_media_analysis_parts", analysis)
    monkeypatch.setattr("src.worker.media_wiring.build_kept_writer", kept)


# Before the broker: prepare_media.


def test_off_it_prepares_nothing_and_touches_no_scratch(monkeypatch, tmp_path):
    monkeypatch.delenv("REPLICATOR_MEDIA_ENABLED", raising=False)
    monkeypatch.setenv("REPLICATOR_MEDIA_SCRATCH_DIR", str(tmp_path / "media"))
    get_settings.cache_clear()

    assert prepare_media(get_settings(), None, topic=TOPIC) is None
    assert not (tmp_path / "media").exists()


def test_on_it_makes_the_scratch_and_names_the_slots_that_fit(monkeypatch, media_env, tmp_path):
    monkeypatch.setenv("REPLICATOR_MEDIA_CONCURRENCY", "3")
    get_settings.cache_clear()
    monkeypatch.setattr("src.worker.media_wiring.scratch_free_bytes", lambda path: 100 * GIB)

    slots = prepare_media(get_settings(), tmp_path / "blobs", topic=TOPIC)

    assert slots == MediaSlots(
        scratch=(tmp_path / "media").resolve(),
        names=("replicator-media-1", "replicator-media-2", "replicator-media-3"),
        topic=TOPIC,
    )
    assert slots.scratch.is_dir()


def test_a_scratch_holding_the_blob_tree_is_refused_at_boot(monkeypatch, media_env, tmp_path):
    monkeypatch.setenv("REPLICATOR_MEDIA_SCRATCH_DIR", str(tmp_path))
    get_settings.cache_clear()

    with pytest.raises(ValueError, match="REPLICATOR_MEDIA_SCRATCH_DIR"):
        prepare_media(get_settings(), tmp_path / "blobs", topic=TOPIC)


# After the shared pieces: build_media.


async def test_one_handler_serves_every_slot_each_reading_its_own_pending(
    monkeypatch, media_env, fake_redis, tmp_path
):
    slots = MediaSlots(scratch=tmp_path, names=("m-1", "m-2"), topic=TOPIC)
    consumers = media_consumers(slots, fake_redis, media_env)
    _parts(monkeypatch)

    async with contextlib.AsyncExitStack() as stack:
        spec = await build_media(
            slots, consumers, _shared(media_env, fake_redis), writers=dict, stack=stack
        )

    assert [loop.consumer for loop in spec.loops] == list(consumers)
    assert [loop.own_pending.consumer for loop in spec.loops] == ["m-1", "m-2"]
    assert {loop.own_pending.topic for loop in spec.loops} == {TOPIC}
    assert {loop.group for loop in spec.loops} == {"replicator.media"}
    assert {loop.spec for loop in spec.loops} == {MEDIA_SPEC}
    assert len({id(loop.handler) for loop in spec.loops}) == 1
    assert {loop.settings.claim_min_idle_ms for loop in spec.loops} == {15_000_000}
    assert spec.ready["media"] == "enabled"
    assert spec.ready["media_consumers"] == ["m-1", "m-2"]


async def test_what_it_opens_is_closed_by_the_stack(monkeypatch, media_env, fake_redis, tmp_path):
    """Its client and its seams go with the stack; a seam that fails is logged, not raised."""
    closed = []
    clients = []
    real_client = src.worker.media_wiring.build_media_client

    def recording_client(settings, **kwargs):
        clients.append(real_client(settings, **kwargs))
        return clients[-1]

    async def failing_seam():
        closed.append("failing")
        raise RuntimeError("seam close failed")

    async def seam():
        closed.append("seam")

    monkeypatch.setattr("src.worker.media_wiring.build_media_client", recording_client)
    _parts(monkeypatch, failing_seam, seam)
    slots = MediaSlots(scratch=tmp_path, names=("m-1",), topic=TOPIC)

    async with contextlib.AsyncExitStack() as stack:
        await build_media(
            slots,
            media_consumers(slots, fake_redis, media_env),
            _shared(media_env, fake_redis),
            writers=dict,
            stack=stack,
        )
        assert not clients[0].is_closed

    assert clients[0].is_closed
    assert sorted(closed) == ["failing", "seam"]


async def test_a_build_that_fails_part_way_still_closes_what_it_opened(
    monkeypatch, media_env, fake_redis, tmp_path
):
    """Registered as it opens, so a later failure cannot leak the client (#399)."""
    clients = []
    real_client = src.worker.media_wiring.build_media_client

    def recording_client(settings, **kwargs):
        clients.append(real_client(settings, **kwargs))
        return clients[-1]

    async def failing_parts(settings, permanent):
        raise RuntimeError("no adoption seams")

    monkeypatch.setattr("src.worker.media_wiring.build_media_client", recording_client)
    monkeypatch.setattr("src.worker.media_wiring.build_media_analysis_parts", failing_parts)
    slots = MediaSlots(scratch=tmp_path, names=("m-1",), topic=TOPIC)

    with pytest.raises(RuntimeError, match="no adoption seams"):
        async with contextlib.AsyncExitStack() as stack:
            await build_media(
                slots,
                media_consumers(slots, fake_redis, media_env),
                _shared(media_env, fake_redis),
                writers=dict,
                stack=stack,
            )

    assert [client.is_closed for client in clients] == [True]


# The pieces, each on its own.


def test_the_reap_bound_is_the_deadline_plus_the_reclaim_idle(monkeypatch, tmp_path):
    monkeypatch.setenv("REPLICATOR_MEDIA_SCRATCH_DIR", str(tmp_path / "media"))
    get_settings.cache_clear()
    settings = get_settings()
    bound = scratch_reap_seconds(settings)
    just_inside = tmp_path / "media" / "inside"
    just_outside = tmp_path / "media" / "outside"
    for directory, age in ((just_inside, bound - 60), (just_outside, bound + 60)):
        directory.mkdir(parents=True)
        (directory / STARTED_MARKER).write_text("")
        _aged(directory / STARTED_MARKER, age)

    prepare_media_scratch(settings, keep=())

    assert bound == 14_400 + 15_000  # 8 h 10 m by default
    assert just_inside.exists()
    assert not just_outside.exists()


async def test_the_media_client_is_guarded_and_follows_no_redirect_itself():
    """Redirects are the fetcher's, hop by hop, so each hop is paced and held."""
    settings = get_settings()
    client = build_media_client(settings)
    try:
        assert client.follow_redirects is False
        assert type(client._transport).__name__ == "GuardedTransport"
        with pytest.raises(Exception, match="refused range|destination"):
            await client.get("http://127.0.0.1:9/")
    finally:
        await client.aclose()
    assert isinstance(client, httpx.AsyncClient)


def test_a_scratch_dir_holding_what_the_worker_keeps_is_refused(monkeypatch, tmp_path):
    """Boot reaps the scratch; a mis-set path must never make that a wipe of the blobs."""
    monkeypatch.setenv("REPLICATOR_MEDIA_SCRATCH_DIR", str(tmp_path))
    get_settings.cache_clear()
    blobs = tmp_path / "blobs"
    blobs.mkdir()
    (blobs / "kept").write_bytes(b"k")

    with pytest.raises(ValueError, match="REPLICATOR_MEDIA_SCRATCH_DIR"):
        prepare_media_scratch(get_settings(), keep=(blobs,))

    assert (blobs / "kept").exists()


def test_a_seed_index_that_will_not_load_adopts_nothing_and_boots(monkeypatch, tmp_path, caplog):
    """Encoding is slower, never wrong: a bad index must not stop the fetch path."""
    bad = tmp_path / "seed.json"
    bad.write_text('{"recipe": "analysis-audio/0", "entries": {}}')
    monkeypatch.setenv("REPLICATOR_MEDIA_SEED_INDEX_FILE", str(bad))
    get_settings.cache_clear()

    assert len(load_media_seed(get_settings())) == 0
    assert "the media seed index will not load" in caplog.text


def test_the_names_are_the_group_s_slots_from_one(monkeypatch):
    monkeypatch.setenv("REPLICATOR_MEDIA_CONCURRENCY", "2")
    get_settings.cache_clear()

    assert media_consumer_names(get_settings()) == ("replicator-media-1", "replicator-media-2")


def test_an_override_names_the_one_loop(monkeypatch):
    monkeypatch.setenv("REPLICATOR_MEDIA_CONSUMER_NAME", "replicator-media-dev")
    get_settings.cache_clear()

    assert media_consumer_names(get_settings()) == ("replicator-media-dev",)


@pytest.mark.parametrize(
    ("concurrency", "free", "loops"),
    [
        # The 60 GiB root, measured 2026-12-20 (#372): 42,758,918,144 B available.
        # Two fit at the 12 GiB ceiling, so N=2 runs as asked.
        (2, 42_758_918_144, 2),
        (8, 42_758_918_144, 2),
        (1, 42_758_918_144, 1),
        # Each loop is 12 GiB x 1.07 = 12.84 GiB, plus the 10 GiB reserve once.
        (3, 10 * GIB + 2 * int(12 * GIB * 1.07), 2),
        (3, 10 * GIB + 3 * int(12 * GIB * 1.07) + 3, 3),
        # The 30 GiB root, measured 2026-12-19: 13,087,350,784 B. Under a 10 GiB reserve
        # it would hold no loop, which is why the reserve waited for the grow (#372).
        (2, 13_087_350_784, 1),
        # Never below one: N=1 behaves as it did before #370, and the ledger waits.
        (2, 0, 1),
    ],
)
def test_the_boot_check_clamps_n_to_what_the_scratch_disk_holds(
    monkeypatch, concurrency, free, loops
):
    monkeypatch.setenv("REPLICATOR_MEDIA_CONCURRENCY", str(concurrency))
    get_settings.cache_clear()

    assert media_loops_that_fit(get_settings(), free) == loops


# Keeping the originals (#388): the permanent bucket's own writer, built at boot.


def _recording_handler(monkeypatch) -> dict:
    seen: dict = {}

    def handler(**kwargs):
        seen.update(kwargs)
        return "the handler"

    monkeypatch.setattr("src.worker.media_wiring.build_media_handler", handler)
    return seen


async def test_the_handler_keeps_into_the_permanent_bucket_at_its_layout(
    monkeypatch, media_env, fake_redis, tmp_path
):
    slots = MediaSlots(scratch=tmp_path, names=("m-1",), topic=TOPIC)
    _parts(monkeypatch)
    seen = _recording_handler(monkeypatch)

    async with contextlib.AsyncExitStack() as stack:
        spec = await build_media(
            slots,
            media_consumers(slots, fake_redis, media_env),
            _shared(media_env, fake_redis),
            writers=dict,
            stack=stack,
        )

    kept = seen["kept"]
    assert kept.writer == "a kept writer"
    assert kept.bucket == "co-gcs-example-permanent"
    assert kept.key_for("a" * 64) == f"blobs/{'a' * 64}.bin"
    assert spec.ready["media_keep_originals"] == "supported"


async def test_no_kept_writer_says_so_on_the_ready_line(
    monkeypatch, media_env, fake_redis, tmp_path
):
    """The opt-in then retries rather than file without its copy; the operator sees why."""
    slots = MediaSlots(scratch=tmp_path, names=("m-1",), topic=TOPIC)
    _parts(monkeypatch, kept_writer=None)
    seen = _recording_handler(monkeypatch)

    async with contextlib.AsyncExitStack() as stack:
        spec = await build_media(
            slots,
            media_consumers(slots, fake_redis, media_env),
            _shared(media_env, fake_redis),
            writers=dict,
            stack=stack,
        )

    assert seen["kept"] is None
    assert spec.ready["media_keep_originals"] == "unavailable"


async def test_the_kept_writer_is_chunked_and_stop_aware_on_the_workers_identity(
    monkeypatch, media_env
):
    built = []

    class Client:
        def __init__(self, **kwargs):
            built.append(kwargs)

        def bucket(self, name):
            return SimpleNamespace(name=name)

    monkeypatch.setattr("src.worker.media_wiring.storage.Client", Client)
    stop = asyncio.Event()

    writer = await build_kept_writer(media_env, stop)

    assert built == [{}], "ADC: the worker's own identity, no alias credentials"
    assert writer._bucket.name == "co-gcs-example-permanent"
    assert writer._chunk == media_env.media_upload_chunk_bytes
    assert writer._timeout == media_env.blob_timeout_seconds
    assert writer._stop is stop


async def test_a_kept_writer_that_cannot_be_built_is_logged_and_none(
    monkeypatch, media_env, caplog
):
    def no_adc(**kwargs):
        raise RuntimeError("no ADC")

    monkeypatch.setattr("src.worker.media_wiring.storage.Client", no_adc)

    with caplog.at_level(logging.ERROR):
        assert await build_kept_writer(media_env, asyncio.Event()) is None

    (record,) = [r for r in caplog.records if r.levelno == logging.ERROR]
    assert "keep_originals" in record.getMessage()
    assert "no ADC" in record.error
