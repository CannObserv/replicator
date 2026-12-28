"""Media's wiring (#362, #370, #371, #399): the scratch, the slots, the client, the handler.

Three steps, each at its place in ``run()``'s boot order:

1. :func:`prepare_media`, before the broker: reap the scratch a crash or a stop left
   past its bound, and clamp the loop count to what the scratch disk holds. A path
   that will not work fails the boot here, like the blob tree.
2. :func:`media_consumers`, beside every other group's consumer: one per slot, all
   in the one group. ``run()`` creates the group at ``0`` with the others.
3. :func:`build_media`, once the shared pieces exist: one handler for every slot,
   its own client (no redirects, no body ceiling), fetch's pacer, holds that outlive
   a restart, and the Gate B cache. Each thing it opens goes on ``run()``'s stack as
   it is opened.
"""

import asyncio
import contextlib
import shutil
import ssl
import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from pathlib import Path
from typing import NamedTuple

import httpx
from co_core.pure.util.blobstore import BlobStore
from co_core_aio.bus import AsyncBusConsumer
from co_core_aio.gcs import AsyncGcsDriver
from co_core_sync.drivers.blobstore import ensure_directory
from google.cloud import storage
from redis.asyncio import Redis

from src.core.config import Settings
from src.core.logging import get_logger
from src.worker.consumers import build_consumer, resolve_consumer_name
from src.worker.egress import DestinationGuard, GuardedTransport, blocked_networks
from src.worker.loop import MEDIA_SPEC, OwnPending
from src.worker.media import STARTED_MARKER, Analysis, Kept, Tools, build_media_handler
from src.worker.media_fetch import MediaFetcher
from src.worker.media_reporter import build_media_publisher, build_media_reporter
from src.worker.media_store import ChunkedWriter, Copier, SeedIndex
from src.worker.media_tools import tool_versions
from src.worker.tls import verify_context
from src.worker.wiring import LoopArgs, LoopSpec, Shared, close_logged

logger = get_logger(__name__)

# The ``worker ready`` field when media is off.
MEDIA_DISABLED = {"media": "disabled"}


@dataclass(frozen=True)
class MediaSlots:
    """What boot decided before the broker: the reaped scratch and the slots that fit."""

    scratch: Path
    names: tuple[str, ...]
    topic: str


def prepare_media(settings: Settings, blob_dir: Path | None, *, topic: str) -> MediaSlots | None:
    """Reap the scratch and clamp the loop count (#371, #370); ``None`` when media is off.

    Nothing is touched when off. The clamp is logged at ERROR with its numbers, and the
    slots it drops keep their pending entries until one reclaim idle hands them on.
    """
    if not settings.media_enabled:
        return None
    scratch = prepare_media_scratch(
        settings,
        keep=tuple(
            path
            for path in (blob_dir, settings.media_holds_dir, settings.media_seed_index_file)
            if path is not None
        ),
    )
    names = media_consumer_names(settings)
    free = scratch_free_bytes(scratch)
    loops = media_loops_that_fit(settings, free)
    if loops < settings.media_concurrency:
        logger.error(
            "media concurrency clamped to what the scratch disk holds",
            extra={
                "media_concurrency": settings.media_concurrency,
                "media_loops": loops,
                "scratch_free_bytes": free,
                "bytes_per_loop": int(settings.media_max_bytes * SCRATCH_PER_COMMAND),
                "media_disk_reserve_bytes": settings.media_disk_reserve_bytes,
                # A dropped slot's pending entries wait out one reclaim idle.
                "stranded_until_reclaim": list(names[loops:]),
            },
        )
    return MediaSlots(scratch=scratch, names=names[:loops], topic=topic)


def media_consumers(
    slots: MediaSlots, client: Redis, settings: Settings
) -> tuple[AsyncBusConsumer, ...]:
    """One consumer per media loop (#370), each its own slot in the one group."""
    return tuple(
        build_consumer(
            client,
            settings,
            topic=slots.topic,
            group=settings.media_consumer_group,
            consumer=name,
        )
        for name in slots.names
    )


async def build_media(
    slots: MediaSlots,
    consumers: tuple[AsyncBusConsumer, ...],
    shared: Shared,
    *,
    writers: Callable[[], dict[str, ChunkedWriter]],
    stack: contextlib.AsyncExitStack,
) -> LoopSpec:
    """One handler for every slot, and a loop per slot reading its own pending first.

    ``writers`` is called where the handler is built, so boot asks for them in the
    order it always has. The settings refuse media without a permanent bucket, so
    ``shared.permanent_stores[0]`` is there.
    """
    settings, client, stop = shared.settings, shared.client, shared.stop
    media_client = build_media_client(settings, verify=verify_context())
    stack.push_async_callback(media_client.aclose)
    fetcher = MediaFetcher(
        client=media_client,
        # Fetch's, so an origin's tolerance is one number (#138's rule).
        pacer=shared.pacer,
        # Fetch's and capture's too (#390), and media alone writes it.
        holds=shared.holds,
        guard=DestinationGuard(blocked=blocked_networks(settings.blocked_destination_cidrs)),
        max_bytes=settings.media_max_bytes,
        disk_reserve_bytes=settings.media_disk_reserve_bytes,
        stop=stop,
    )
    permanent = shared.permanent_stores[0]
    parts = await build_media_analysis_parts(settings, permanent)
    for close in parts.closers:
        stack.push_async_callback(
            close_logged, close, logger=logger, message="failed to close a media seam"
        )
    seed = load_media_seed(settings) if parts.copier is not None else SeedIndex({})
    # Keeping the originals (#388): the permanent bucket's own writer. None where it
    # could not be built; a command that asks to keep then retries, never files bare.
    kept_writer = await build_kept_writer(settings, stop)
    handler = build_media_handler(
        fetcher=fetcher,
        aliases=shared.aliases,
        writers=writers(),
        analysis=Analysis(
            store=permanent,
            seed=seed,
            copier=parts.copier,
            source_md5=parts.source_md5,
            store_key=permanent.key_for,
            timeout_seconds=int(settings.replicate_write_timeout_seconds),
        ),
        kept=(
            None
            if kept_writer is None
            else Kept(
                writer=kept_writer,
                bucket=settings.permanent_bucket,
                key_for=permanent.key_for,
            )
        ),
        scratch_dir=slots.scratch,
        deadline_seconds=settings.media_max_seconds,
        complete=build_media_publisher(client=client),
        stop=stop,
        # The versions every fact names (CR 2): the rendition id names the
        # recipe, and two builds may encode different bytes for it.
        tools=Tools(versions=tool_versions),
    )
    # Its own reclaim idle, longer than its deadline: the ACL grants no XCLAIM, so
    # nothing heartbeats a running command, and fetch's minute would hand it to a peer
    # mid-fetch — a sibling loop here included.
    loop_settings = settings.model_copy(
        update={"claim_min_idle_ms": settings.media_claim_min_idle_ms}
    )
    loops = tuple(
        LoopArgs(
            consumer=consumer,
            group=settings.media_consumer_group,
            settings=loop_settings,
            handler=handler,
            reporter=build_media_reporter(client=client),
            spec=MEDIA_SPEC,
            # Its own abandoned command first, with its kept scratch (#371).
            own_pending=OwnPending(
                client=client,
                topic=slots.topic,
                group=settings.media_consumer_group,
                consumer=name,
            ),
        )
        for name, consumer in zip(slots.names, consumers, strict=True)
    )
    # The deadline and the idle Archiver and the broker size against (archiver#662,
    # broker#185); the ceiling and the reserve the disk is checked by (#372).
    ready = {
        "media": "enabled",
        "media_group": settings.media_consumer_group,
        "media_consumer": slots.names[0],
        "media_consumers": list(slots.names),
        "media_concurrency": settings.media_concurrency,
        "media_max_seconds": settings.media_max_seconds,
        "media_max_bytes": settings.media_max_bytes,
        "media_disk_reserve_bytes": settings.media_disk_reserve_bytes,
        "media_claim_min_idle_ms": settings.media_claim_min_idle_ms,
        "media_seed_entries": len(seed),
        # Whether this worker honours keep_originals (#388 decision 7), for the operator:
        # Archiver reads each output's kept_uri, not this.
        "media_keep_originals": "unavailable" if kept_writer is None else "supported",
    }
    return LoopSpec(loops=loops, ready=ready)


def build_media_client(
    settings: Settings, *, verify: ssl.SSLContext | bool = True
) -> httpx.AsyncClient:
    """The media fetcher's client: the destination guard, and **no redirect of its own** (#362).

    ``follow_redirects=False`` because the fetcher follows each hop itself, so every
    hop is paced, checked against the holds, and stopped on a 429/503 like the first
    one. No body ceiling transport: the fetcher counts against
    ``REPLICATOR_MEDIA_MAX_BYTES`` while it streams to disk, and fetch's
    ``REPLICATOR_MAX_BLOB_BYTES`` would refuse every video. No command scope or
    cookie jar either: a media command carries no credentials.
    """
    return httpx.AsyncClient(
        transport=GuardedTransport(
            httpx.AsyncHTTPTransport(verify=verify),
            blocked=blocked_networks(settings.blocked_destination_cidrs),
        ),
        follow_redirects=False,
    )


def media_consumer_names(settings: Settings) -> tuple[str, ...]:
    """The media loops' consumers: the group's slots ``-1``..``-N`` (#370).

    ``-1`` is the name the single loop always had, so its registration and pending
    list carry over. An override names the one loop the settings allow it.
    """
    if settings.media_consumer_name:
        return (settings.media_consumer_name,)
    group = settings.media_consumer_group
    return tuple(
        resolve_consumer_name(group, slot) for slot in range(1, settings.media_concurrency + 1)
    )


# What one media command holds on scratch, as a multiple of the ceiling: a TVW video and
# what is derived from it (#362 pre-flight, correction 1). **TVW's figure, kept by choice
# (CR 2):** a YouTube `full` holds audio, video and the remux at once, ~2x. The boot
# clamp admits loops on TVW's figure; a YouTube remux short of room is `room`'s transient,
# and it loses its scratch to the redelivery 4 h 10 m later.
SCRATCH_PER_COMMAND = 1.07


def scratch_free_bytes(scratch: Path) -> int:
    """What ``room`` measures: the scratch filesystem's free bytes, after root's reserve."""
    return shutil.disk_usage(scratch).free


def media_loops_that_fit(settings: Settings, free_bytes: int) -> int:
    """``REPLICATOR_MEDIA_CONCURRENCY``, clamped to what the scratch disk holds (#370).

    Each loop may hold ``SCRATCH_PER_COMMAND`` x ``REPLICATOR_MEDIA_MAX_BYTES``, beside
    one reserve: ``room``'s rule, measured once at boot after the reap. **Never below
    one**: one loop is what ran before #370, and its shortfall is ``room``'s to wait
    out. Clamped rather than refused, so a disk that filled doesn't take media down.
    """
    per_loop = int(settings.media_max_bytes * SCRATCH_PER_COMMAND)
    fits = (free_bytes - settings.media_disk_reserve_bytes) // per_loop
    return max(1, min(settings.media_concurrency, fits))


class MediaAnalysisParts(NamedTuple):
    """What adopting a Gate B analysis copy needs (#362): a copier into the permanent
    bucket, a reader of the cached copy's md5, and what to close at shutdown.

    ``copier`` is ``None`` where nothing could be built; the seed index is then left
    empty and every analysis copy is encoded — slower, never wrong.
    """

    copier: Copier | None
    source_md5: Callable[[str, str], Awaitable[str | None]] | None
    closers: tuple[Callable[[], Awaitable[None]], ...]


async def build_media_analysis_parts(
    settings: Settings, permanent: BlobStore
) -> MediaAnalysisParts:
    """The adoption seams, on the worker's own identity (ADC) (#362).

    The copy is server-side (``rewrite``), from the Gate B bucket into the permanent
    one, so the worker needs read on the cache and create on the permanent bucket —
    the second it already holds for persist. A failure to build is logged and adopts
    nothing.
    """
    try:
        copier = AsyncGcsDriver(settings.permanent_bucket)
        reader = await asyncio.to_thread(storage.Client)
    except Exception as exc:
        logger.error(
            "could not build the Gate B adoption seams — every analysis copy is encoded",
            extra={"error": f"{type(exc).__name__}: {exc}"},
        )
        return MediaAnalysisParts(copier=None, source_md5=None, closers=())

    def _md5(bucket: str, key: str) -> str | None:
        blob = reader.bucket(bucket).get_blob(key, timeout=settings.blob_timeout_seconds)
        return None if blob is None else blob.md5_hash

    async def source_md5(bucket: str, key: str) -> str | None:
        try:
            return await asyncio.to_thread(_md5, bucket, key)
        except Exception as exc:
            # Encode instead: a cache that cannot be read is a cache that is not there.
            logger.warning(
                "could not read a cached analysis copy",
                extra={"bucket": bucket, "key": key, "error": f"{type(exc).__name__}: {exc}"},
            )
            return None

    return MediaAnalysisParts(copier=copier, source_md5=source_md5, closers=(copier.aclose,))


async def build_kept_writer(settings: Settings, stop: asyncio.Event) -> ChunkedWriter | None:
    """The permanent bucket's chunked writer, for keeping the originals (#388).

    On the worker's own identity (ADC), which already creates objects there for persist
    and the analysis copy: no alias, no new grant. Chunked and stop-aware like the
    destination's, so a 12 GiB original holds no SIGTERM. ``storage.Client()`` resolves
    ADC, so it is built once, here, off the loop. A failure is logged and returns
    ``None``: ``keep_originals`` then retries, and fetch and the rest go on.
    """
    try:
        gcs = await asyncio.to_thread(storage.Client)
    except Exception as exc:
        logger.error(
            "could not build the permanent-store writer — keep_originals commands will retry",
            extra={"error": f"{type(exc).__name__}: {exc}"},
        )
        return None
    return ChunkedWriter(
        gcs.bucket(settings.permanent_bucket),
        chunk_bytes=settings.media_upload_chunk_bytes,
        # One chunk is one object-store operation: the blob timeout, as the destination's.
        timeout_seconds=settings.blob_timeout_seconds,
        stop=stop,
    )


def load_media_seed(settings: Settings) -> SeedIndex:
    """The Gate B seed index, or an empty one if it will not load (#362).

    Logged at ERROR and not raised: an unreadable index costs encoding time, never a
    wrong byte, and must not stop the fetch path. Its size is in ``worker ready``.
    """
    try:
        return SeedIndex.load(settings.media_seed_index_file)
    except Exception as exc:
        logger.error(
            "the media seed index will not load — every analysis copy is encoded",
            extra={
                "media_seed_index_file": str(settings.media_seed_index_file),
                "error": f"{type(exc).__name__}: {exc}",
            },
        )
        return SeedIndex({})


def scratch_reap_seconds(settings: Settings) -> float:
    """How old a command's scratch must be before boot reaps it (#371).

    A delivery runs at most ``REPLICATOR_MEDIA_MAX_SECONDS``, and a command left
    pending is handed back within ``REPLICATOR_MEDIA_CLAIM_MIN_IDLE_MS`` of its last
    delivery, so a directory whose last delivery began longer ago than both has no
    resume coming here: 8 h 10 m by default.
    """
    return settings.media_max_seconds + settings.media_claim_min_idle_ms / 1000


def _last_started(directory: Path) -> float:
    """When a command's last delivery began: its marker, else the directory itself."""
    try:
        return (directory / STARTED_MARKER).stat().st_mtime
    except FileNotFoundError:
        return directory.stat().st_mtime


def prepare_media_scratch(
    settings: Settings, keep: tuple[Path, ...], *, now: Callable[[], float] = time.time
) -> Path:
    """Reap the media scratch a crash or a stop left past its bound, and make it (#362, #371).

    A stop keeps its command's directory for a resume (#371), and a SIGKILL or an
    OOM keeps it too; the media loop's boot pass hands the command back at once. A
    directory whose last delivery began before ``scratch_reap_seconds`` has no
    resume coming, and anything that is not a command directory is never one:
    both are deleted. **Refused if it holds anything ``keep`` names** (the blob
    tree, the holds): a mis-set ``REPLICATOR_MEDIA_SCRATCH_DIR`` must never become a
    reap of what the worker keeps.
    """
    scratch = settings.media_scratch_dir.resolve()
    for kept in keep:
        kept = kept.resolve()
        if kept == scratch or scratch in kept.parents:
            raise ValueError(
                f"REPLICATOR_MEDIA_SCRATCH_DIR={scratch} holds {kept}; "
                "boot reaps the scratch directory, so it must hold nothing else"
            )
    oldest = now() - scratch_reap_seconds(settings)
    reaped = resumable = 0
    try:
        if scratch.exists():
            for entry in scratch.iterdir():
                if not entry.is_dir() or entry.is_symlink():
                    entry.unlink()
                elif _last_started(entry) < oldest:
                    shutil.rmtree(entry)
                    reaped += 1
                else:
                    resumable += 1
        ensure_directory(scratch)
    except OSError as exc:
        logger.error(
            "media scratch directory is not usable",
            extra={"media_scratch_dir": str(scratch), "errno": exc.errno},
        )
        raise
    if reaped or resumable:
        logger.info(
            "reaped the media scratch",
            extra={"reaped": reaped, "kept_for_a_resume": resumable},
        )
    return scratch
