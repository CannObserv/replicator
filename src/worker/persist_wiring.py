"""Persist's wiring (#114 step 6, #189, #399): its consumer and its loop.

Off unless an operator turns it on, and off is not caution alone: the consumer's
group is created at boot, and a broker that has not granted ``content.persist``
refuses ``XGROUP CREATE`` — the one refusal that does not retry (broker#64) — so a
loop started by default would stop the whole worker, fetch included.
"""

from co_core_aio.bus import AsyncBusConsumer
from redis.asyncio import Redis

from src.core.config import Settings
from src.worker.consumers import build_consumer, consumer_name_for
from src.worker.loop import PERSIST_SPEC
from src.worker.persist import StoreFamily, build_persist_handler
from src.worker.persist_reporter import build_persist_reporter, build_persisted_publisher
from src.worker.wiring import LoopArgs, LoopSpec, Shared

# The ``worker ready`` field when persist is off.
PERSIST_DISABLED = {"persist": "disabled"}


def persist_consumer(client: Redis, settings: Settings, *, topic: str) -> AsyncBusConsumer | None:
    """The persist group's consumer, **only when an operator turned it on**."""
    if not settings.persist_enabled:
        return None
    return build_consumer(client, settings, topic=topic, group=settings.persist_consumer_group)


def build_persist(
    consumer: AsyncBusConsumer | None, shared: Shared, *, captures: StoreFamily | None
) -> LoopSpec | None:
    """The persist loop: from the temp store into the permanent one; ``None`` when off.

    The settings refuse persist without a permanent bucket, so
    ``shared.permanent_stores[0]`` is there. A capture is kept with captures, never
    in the raw permanent store (#189): ``captures`` is that family, on a host with a
    capture bucket.
    """
    if consumer is None:
        return None
    settings, client = shared.settings, shared.client
    loop = LoopArgs(
        consumer=consumer,
        group=settings.persist_consumer_group,
        settings=settings,
        handler=build_persist_handler(
            store=shared.store,
            permanent=shared.permanent_stores[0],
            captures=captures,
            complete=build_persisted_publisher(client=client),
        ),
        reporter=build_persist_reporter(client=client),
        spec=PERSIST_SPEC,
    )
    # Whether this worker keeps blobs (#114 step 6), and as whom.
    ready = {
        "persist": "enabled",
        "persist_group": settings.persist_consumer_group,
        "persist_consumer": consumer_name_for(settings, settings.persist_consumer_group),
    }
    return LoopSpec(loops=(loop,), ready=ready)
