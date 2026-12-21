"""Replicate's wiring (#29, #189, #399): its consumer and its loop.

The second command stream: its own group, its own PEL, its own dedupe namespace —
everything a competing-consumer command stream needs not to interfere with the
first one. Always on: with no alias provisioned every command is refused with an
accurate reason and a real fact (contract T5), which is what lets an issuer build
against it before the writers land.

The writers are not built here: one driver per provisioned binding, constructed
once at boot and shared with media's (#391), so ``run()`` hands them in.
"""

from collections.abc import Mapping, Sequence

from co_core.pure.util.blobstore import BlobStore
from co_core_aio.bus import AsyncBusConsumer
from redis.asyncio import Redis

from src.core.config import Settings
from src.worker.consumers import build_consumer, consumer_name_for
from src.worker.loop import REPLICATE_SPEC
from src.worker.replicate import ConditionalWriter, build_replicate_handler
from src.worker.replicate_reporter import build_completion_publisher, build_replicate_reporter
from src.worker.wiring import LoopArgs, LoopSpec, Shared


def replicate_consumer(client: Redis, settings: Settings, *, topic: str) -> AsyncBusConsumer:
    """The replicate group's consumer, built on every host."""
    return build_consumer(client, settings, topic=topic, group=settings.replicate_consumer_group)


def build_replicate(
    consumer: AsyncBusConsumer,
    shared: Shared,
    *,
    refused: Sequence[BlobStore],
    writers: Mapping[str, ConditionalWriter],
) -> LoopSpec:
    """The replicate loop: same machinery as fetch's, a different spec (#29).

    Its sources are the temp store and every permanent one; ``refused`` names the
    captures stores, which are not published (archiver#411) — refused by name, not
    by being absent from the sources (#189).
    """
    settings, client = shared.settings, shared.client
    loop = LoopArgs(
        consumer=consumer,
        group=settings.replicate_consumer_group,
        settings=settings,
        handler=build_replicate_handler(
            store=shared.store,
            permanent_stores=shared.permanent_stores,
            refused_stores=refused,
            aliases=shared.aliases,
            writers=writers,
            # The success fact is the handler's to publish, exactly as
            # blob_available is the byte path's — the loop sees failures.
            complete=build_completion_publisher(client=client),
            write_timeout_seconds=settings.replicate_write_timeout_seconds,
        ),
        reporter=build_replicate_reporter(client=client),
        spec=REPLICATE_SPEC,
    )
    # Recomputed rather than read back off the reader: AsyncBusConsumer keeps its
    # consumer name private. Through the function ``build_consumer`` used, so the
    # name logged is the name registered by construction (#77).
    ready = {
        "replicate_group": settings.replicate_consumer_group,
        "replicate_consumer": consumer_name_for(settings, settings.replicate_consumer_group),
    }
    return LoopSpec(loops=(loop,), ready=ready)
