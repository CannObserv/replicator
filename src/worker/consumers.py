"""Each command group's consumer, and the name it registers under (#77, #370).

Shared by run() and every kind's wiring module (#399), so the naming rule has one
site however many modules build a consumer.
"""

from co_core.pure.adapters.bus import streams
from co_core_aio.bus import AsyncBusConsumer
from redis.asyncio import Redis

from src.core.config import Settings


def resolve_consumer_name(group: str, slot: int = 1) -> str:
    """Name this worker within ``group`` — the group, dashed, plus a slot ordinal.

    ``replicator.fetch`` -> ``replicator-fetch-1``. **Stable across restarts and
    across VM moves, on purpose** (#77, archiver#156). The previous spelling was
    ``replicator@{gethostname()}``, and a consumer registration persists in the
    group until an explicit ``XGROUP DELCONSUMER`` that nothing calls — so every
    hostname change minted a fresh registration and abandoned the old one along
    with whatever sat in its PEL, reclaimable only by an ``XAUTOCLAIM`` at
    ``min_idle_time``. A stable name makes a restart *reuse* its registration, so
    the leak cannot recur rather than needing a periodic sweep or a shutdown hook
    that a ``SIGKILL`` would skip anyway.

    It also fixes a misattribution, and this repo had it worse than archiver did:
    the shared VM's hostname is literally ``watcher``, so a host-derived name reads
    as the Watcher service's consumer on a broker all three services share.

    Derived from the group rather than written out per call site so the next group
    consumer inherits the convention instead of copying a literal — which is also
    what makes it per-group for free, and replicator runs two.

    The ``-1`` is a slot, not decoration: the unit runs exactly one worker, so a
    pid would carry no information a log line does not. A multi-consumer
    deployment assigns ``-2`` upward via ``REPLICATOR_CONSUMER_NAME``. The media
    loops are the one in-process exception (#370): ``slot`` numbers them, so in the
    media group ``-1``..``-N`` are this worker's own, and a second worker's
    ``REPLICATOR_MEDIA_CONSUMER_NAME`` must be none of them or the two share a
    pending list (CR 5).
    """
    return f"{group.replace('.', '-')}-{slot}"


def consumer_name_for(settings: Settings, group: str) -> str:
    """This worker's name in ``group``: its own override, else the derivation.

    **The single site for the precedence rule** (CR round 1). It was written out
    at each of three call sites — the reader and the two journal lines — which
    agreed only because their ``group`` arguments were kept in step by hand. A
    journal line naming a consumer the broker never registered is worse than no
    line at all: it sends an operator to ``XINFO`` after something that is not
    there.

    The override is **per group**, keyed off which group was asked for, because a
    single process-wide name applied to both loops put a ``replicator-fetch-…``
    consumer inside ``replicator.replicate``. Distinct names, so no shared PEL —
    but a name that misstates its group is the defect #77 exists to remove, and
    it arrived through the invocation the docs tell a developer to use.
    ``_the_command_groups_stay_distinct`` is what makes the group a sound key.

    An empty override (``REPLICATOR_CONSUMER_NAME=``) is falsy and so reads as
    unset rather than registering a nameless consumer.
    """
    overrides = {
        settings.replicate_consumer_group: settings.replicate_consumer_name,
        settings.persist_consumer_group: settings.persist_consumer_name,
        settings.capture_consumer_group: settings.capture_consumer_name,
        settings.media_consumer_group: settings.media_consumer_name,
    }
    override = overrides.get(group, settings.consumer_name)
    return override or resolve_consumer_name(group)


def build_consumer(
    client: Redis,
    settings: Settings,
    *,
    topic: str = streams.CONTENT_FETCH,
    group: str | None = None,
    consumer: str | None = None,
) -> AsyncBusConsumer:
    """Wire an ``AsyncBusConsumer`` for the ``content.fetch`` command stream.

    ``content.fetch`` carries command semantics, so there is exactly one group
    cluster-wide (``replicator.fetch``) whose members compete for messages —
    unlike a fact stream, where each consuming service gets its own group.

    ``topic`` is a defaulted argument rather than a setting: the only caller that
    moves it is a live-broker test, which must consume from a scratch stream
    because a frame added to the real ``content.fetch`` would be fetched for real
    by the running service. Configuration would make the production stream an
    operator's typo away, and there is no deployment that wants a different one.

    ``group`` defaults to the fetch group and is passed explicitly by the
    replicate loop (#29). One group per *stream*, never one shared across both —
    though **not** for the reason this docstring gave until CR round 2. A group is
    identified by *(stream key, group name)*, so a shared name is two unrelated
    groups with separate PELs, and ``claim_stale`` on one provably cannot reach the
    other's (``test_a_group_name_is_scoped_to_its_stream``). The collision is
    refused by ``_the_command_groups_stay_distinct`` because the consumer-name
    override is keyed by group, and because two same-named groups in ``XINFO`` are
    a misreading waiting to happen on a broker three services share.

    The consumer name comes from whichever group that resolves to, so each loop
    registers under its own — its group's override if one is set, else the
    derivation (#77, CR round 1). ``consumer`` names a media loop's slot (#370).
    """
    resolved_group = group or settings.consumer_group
    return AsyncBusConsumer(
        client,
        topic=topic,
        group=resolved_group,
        consumer=consumer or consumer_name_for(settings, resolved_group),
    )
