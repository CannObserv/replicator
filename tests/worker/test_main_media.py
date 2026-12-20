"""The media loop at startup (#362): off unless an operator turns it on.

On, its group is created at ``0`` (capture's reason: Replicator can't prove the stream
empty), scratch is reaped by age (#371), and its loop runs with the media reclaim idle,
not fetch's, reading its own pending entries first.
"""

import asyncio
import json
import os
import time

import httpx
import pytest

import src.worker.main
from src.core.config import get_settings
from src.worker.main import (
    build_media_client,
    consumer_name_for,
    media_consumer_names,
    media_loops_that_fit,
    run,
)
from src.worker.media import STARTED_MARKER

MEDIA_TOPIC = "replicator.test.media"


@pytest.fixture(autouse=True)
def _boot(monkeypatch, tmp_path, fake_redis):
    monkeypatch.setenv("REPLICATOR_READ_BLOCK_MS", "50")
    monkeypatch.setenv("REPLICATOR_BLOB_DIR", str(tmp_path / "blobs"))
    monkeypatch.setenv("REPLICATOR_MEDIA_SCRATCH_DIR", str(tmp_path / "media"))
    monkeypatch.setenv("REPLICATOR_MEDIA_HOLDS_DIR", str(tmp_path / "holds"))
    get_settings.cache_clear()
    monkeypatch.setattr("src.worker.main.Redis.from_url", lambda *a, **kw: fake_redis)


def _loops_started(monkeypatch) -> list:
    started: list = []

    async def stub_run_loop(*, spec, **kwargs):
        started.append((spec.label, kwargs))

    monkeypatch.setattr("src.worker.main.run_loop", stub_run_loop)
    return started


class FakeStore:
    def uri_for(self, digest):
        return f"gs://co-gcs-example-permanent/blobs/{digest}.bin"

    def key_for(self, digest):
        return f"blobs/{digest}.bin"


def _media_on(monkeypatch):
    monkeypatch.setenv("REPLICATOR_MEDIA_ENABLED", "true")
    monkeypatch.setenv("REPLICATOR_PERMANENT_BUCKET", "co-gcs-example-permanent")
    get_settings.cache_clear()
    monkeypatch.setattr("src.worker.main.build_permanent_stores", lambda settings: (FakeStore(),))
    built = {}

    async def analysis(settings, permanent):
        built["permanent"] = permanent
        return src.worker.main.MediaAnalysisParts(copier=None, source_md5=None, closers=())

    monkeypatch.setattr("src.worker.main.build_media_analysis_parts", analysis)
    monkeypatch.setattr("src.worker.main.build_media_writers", lambda aliases, settings, stop: {})
    return built


def _ready(capsys) -> dict:
    lines = [json.loads(line) for line in capsys.readouterr().out.splitlines() if line.strip()]
    (ready,) = [line for line in lines if line.get("message") == "worker ready"]
    return ready


async def test_off_by_default_the_media_stream_is_never_touched(monkeypatch, fake_redis, capsys):
    monkeypatch.delenv("REPLICATOR_MEDIA_ENABLED", raising=False)
    get_settings.cache_clear()
    started = _loops_started(monkeypatch)

    await run(asyncio.Event(), media_topic=MEDIA_TOPIC)

    assert not await fake_redis.exists(MEDIA_TOPIC)
    assert "content.media" not in [label for label, _ in started]
    assert _ready(capsys)["media"] == "disabled"


async def test_on_it_creates_its_group_at_zero_and_consumes_with_its_own_idle(
    monkeypatch, fake_redis, capsys
):
    _media_on(monkeypatch)
    await fake_redis.xadd(MEDIA_TOPIC, {"early": "entry"})
    started = _loops_started(monkeypatch)

    await run(asyncio.Event(), media_topic=MEDIA_TOPIC)

    (group,) = await fake_redis.xinfo_groups(MEDIA_TOPIC)
    assert group["name"] in (b"replicator.media", "replicator.media")
    assert group["last-delivered-id"] in (b"0-0", "0-0")
    labels = dict(started)
    media = labels["content.media"]
    assert media["group"] == "replicator.media"
    # The media idle outlasts the deadline; every other loop keeps fetch's.
    assert media["settings"].claim_min_idle_ms == 15_000_000
    assert labels["content.fetch"]["settings"].claim_min_idle_ms == 60_000
    ready = _ready(capsys)
    assert ready["media"] == "enabled"
    assert ready["media_group"] == "replicator.media"
    assert ready["media_max_seconds"] == 14_400
    assert ready["media_max_bytes"] == 12 * 1024**3
    # The reserve is read off the line, not inferred from the code and the env (#372).
    assert ready["media_disk_reserve_bytes"] == 10 * 1024**3


async def test_fetch_and_media_share_one_pacer(monkeypatch, fake_redis):
    """An origin's tolerance is one number however it is asked (#138's rule)."""
    _media_on(monkeypatch)
    _loops_started(monkeypatch)
    pacers = {}
    real_fetch = src.worker.main.build_handler
    real_fetcher = src.worker.main.MediaFetcher

    def fetch(**kwargs):
        pacers["fetch"] = kwargs["pacer"]
        return real_fetch(**kwargs)

    def fetcher(**kwargs):
        pacers["media"] = kwargs["pacer"]
        return real_fetcher(**kwargs)

    monkeypatch.setattr("src.worker.main.build_handler", fetch)
    monkeypatch.setattr("src.worker.main.MediaFetcher", fetcher)

    await run(asyncio.Event(), media_topic=MEDIA_TOPIC)

    assert pacers["fetch"] is pacers["media"]


async def test_only_the_media_loop_reads_its_own_pending_entries_at_boot(monkeypatch, fake_redis):
    """#371 Finding 1: an abandoned media command resumes at once, not in 4 h 10 m."""
    _media_on(monkeypatch)
    started = _loops_started(monkeypatch)

    await run(asyncio.Event(), media_topic=MEDIA_TOPIC)

    labels = dict(started)
    own = labels["content.media"]["own_pending"]
    assert (own.topic, own.group, own.consumer) == (
        MEDIA_TOPIC,
        "replicator.media",
        consumer_name_for(get_settings(), "replicator.media"),
    )
    assert own.after == "0-0"
    for label, kwargs in started:
        if label != "content.media":
            assert kwargs.get("own_pending") is None, label


# A day: far past the default bound (4 h + 4 h 10 m).
_LONG_AGO = 24 * 3600


def _aged(path, seconds_ago):
    stamp = time.time() - seconds_ago
    os.utime(path, (stamp, stamp))


async def test_boot_reaps_a_crash_s_scratch_by_age_and_keeps_a_fresh_one(
    monkeypatch, fake_redis, tmp_path
):
    """#371 Finding 6: kept for a resume, reaped past the deadline plus the reclaim idle."""
    _media_on(monkeypatch)
    _loops_started(monkeypatch)
    scratch = tmp_path / "media"
    stale = scratch / "01JOLD"
    fresh = scratch / "01JNEW"
    unmarked = scratch / "01JUNMARKED"
    for directory in (stale, fresh, unmarked):
        directory.mkdir(parents=True)
        (directory / "video.mp4.part").write_bytes(b"x" * 100)
    (stale / STARTED_MARKER).write_text("")
    _aged(stale / STARTED_MARKER, _LONG_AGO)
    (fresh / STARTED_MARKER).write_text("")
    _aged(fresh / STARTED_MARKER, 3600)
    # A directory with no marker falls back to its own mtime.
    _aged(unmarked, _LONG_AGO)
    stray = scratch / "stray-file"
    stray.write_bytes(b"x")

    await run(asyncio.Event(), media_topic=MEDIA_TOPIC)

    assert not stale.exists()
    assert not unmarked.exists()
    assert not stray.exists()
    assert (fresh / "video.mp4.part").read_bytes() == b"x" * 100


def test_the_reap_bound_is_the_deadline_plus_the_reclaim_idle(monkeypatch, tmp_path):
    from src.worker.main import prepare_media_scratch, scratch_reap_seconds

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


def test_the_media_override_moves_only_its_own_group(monkeypatch):
    monkeypatch.setenv("REPLICATOR_MEDIA_CONSUMER_NAME", "replicator-media-dev")
    get_settings.cache_clear()
    settings = get_settings()

    assert consumer_name_for(settings, settings.media_consumer_group) == "replicator-media-dev"
    for group in (
        settings.consumer_group,
        settings.replicate_consumer_group,
        settings.persist_consumer_group,
        settings.capture_consumer_group,
    ):
        assert consumer_name_for(settings, group) != "replicator-media-dev"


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
    from src.worker.main import prepare_media_scratch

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
    from src.worker.main import load_media_seed

    bad = tmp_path / "seed.json"
    bad.write_text('{"recipe": "analysis-audio/0", "entries": {}}')
    monkeypatch.setenv("REPLICATOR_MEDIA_SEED_INDEX_FILE", str(bad))
    get_settings.cache_clear()

    assert len(load_media_seed(get_settings())) == 0
    assert "the media seed index will not load" in caplog.text


def test_a_checkout_builds_no_media_writer(monkeypatch):
    """Media's writers take the release check replicate's do (#52)."""
    from src.worker.aliases import AliasBinding, AliasTable
    from src.worker.main import build_media_writers

    monkeypatch.setattr("src.worker.main.checkout_refusal", lambda: "not a release")
    built = []
    monkeypatch.setattr("src.worker.main.storage.Client", lambda *a, **kw: built.append(kw))
    aliases = AliasTable(bindings={"gdrive-x": AliasBinding(provider="gcs", bucket="b")})

    assert build_media_writers(aliases, get_settings(), asyncio.Event()) == {}
    assert built == []


def test_each_writable_binding_gets_a_chunked_writer(monkeypatch):
    from src.worker.aliases import AliasBinding, AliasTable
    from src.worker.main import build_media_writers
    from src.worker.media_store import ChunkedWriter

    monkeypatch.setattr("src.worker.main.checkout_refusal", lambda: None)

    class Client:
        def bucket(self, name):
            return name

    monkeypatch.setattr("src.worker.main.storage.Client", lambda *a, **kw: Client())
    aliases = AliasTable(
        bindings={
            "media": AliasBinding(provider="gcs", bucket="co-gcs-media"),
            "other": AliasBinding(provider="s3", bucket="x"),
        }
    )

    writers = build_media_writers(aliases, get_settings(), asyncio.Event())

    assert list(writers) == ["media"]
    assert isinstance(writers["media"], ChunkedWriter)
    # One chunk is one object-store operation: the timeout already in the stop budget.
    assert writers["media"]._timeout == get_settings().blob_timeout_seconds


async def test_the_facts_report_the_hosts_tool_versions(monkeypatch, fake_redis):
    """CR 2: the charter's carve-out rests on every fact naming its encoder."""
    _media_on(monkeypatch)
    _loops_started(monkeypatch)
    seen = {}
    real = src.worker.main.build_media_handler

    def handler(**kwargs):
        seen["tools"] = kwargs.get("tools")
        return real(**kwargs)

    monkeypatch.setattr("src.worker.main.build_media_handler", handler)

    await run(asyncio.Event(), media_topic=MEDIA_TOPIC)

    assert seen["tools"] is not None
    assert seen["tools"].versions is src.worker.main.tool_versions


# More than one media command at a time (#370).

GIB = 1024**3


def _media_loops(started) -> list[dict]:
    return [kwargs for label, kwargs in started if label == "content.media"]


def _scratch_free(monkeypatch, free):
    monkeypatch.setattr("src.worker.main.scratch_free_bytes", lambda path: free)


async def test_n_media_loops_each_read_as_their_own_consumer(monkeypatch, fake_redis, capsys):
    """N consumers, ``-1`` unchanged, each with its own history pass; one group."""
    monkeypatch.setenv("REPLICATOR_MEDIA_CONCURRENCY", "3")
    _media_on(monkeypatch)
    _scratch_free(monkeypatch, 100 * GIB)
    started = _loops_started(monkeypatch)

    await run(asyncio.Event(), media_topic=MEDIA_TOPIC)

    loops = _media_loops(started)
    names = ["replicator-media-1", "replicator-media-2", "replicator-media-3"]
    # co-core keeps the name private; the history pass and the reader must agree on it.
    assert [loop["consumer"]._consumer for loop in loops] == names
    assert [loop["own_pending"].consumer for loop in loops] == names
    assert {loop["group"] for loop in loops} == {"replicator.media"}
    assert {loop["settings"].claim_min_idle_ms for loop in loops} == {15_000_000}
    # One handler, so one fetcher: its pace locks, slots and ledger span every loop.
    assert len({id(loop["handler"]) for loop in loops}) == 1
    ready = _ready(capsys)
    assert ready["media_concurrency"] == 3
    assert ready["media_consumers"] == names
    assert ready["media_consumer"] == "replicator-media-1"


async def test_the_default_is_one_loop_named_as_before(monkeypatch, fake_redis, capsys):
    _media_on(monkeypatch)
    started = _loops_started(monkeypatch)

    await run(asyncio.Event(), media_topic=MEDIA_TOPIC)

    (loop,) = _media_loops(started)
    assert loop["consumer"]._consumer == "replicator-media-1"
    assert _ready(capsys)["media_consumers"] == ["replicator-media-1"]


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


async def test_a_clamped_boot_says_so_with_its_numbers(monkeypatch, fake_redis, capsys):
    monkeypatch.setenv("REPLICATOR_MEDIA_CONCURRENCY", "3")
    _media_on(monkeypatch)
    _scratch_free(monkeypatch, 13_087_350_784)
    started = _loops_started(monkeypatch)

    await run(asyncio.Event(), media_topic=MEDIA_TOPIC)

    assert len(_media_loops(started)) == 1
    lines = [json.loads(line) for line in capsys.readouterr().out.splitlines() if line.strip()]
    (clamp,) = [line for line in lines if "clamped" in line.get("message", "")]
    assert clamp["level"] == "ERROR"
    assert clamp["media_concurrency"] == 3
    assert clamp["media_loops"] == 1
    assert clamp["scratch_free_bytes"] == 13_087_350_784
    assert clamp["bytes_per_loop"] == int(12 * GIB * 1.07)
    assert clamp["stranded_until_reclaim"] == ["replicator-media-2", "replicator-media-3"]
    (ready,) = [line for line in lines if line.get("message") == "worker ready"]
    assert ready["media_concurrency"] == 3
    assert ready["media_consumers"] == ["replicator-media-1"]
