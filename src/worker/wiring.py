"""What a command kind's wiring hands run() (#399): its loops and its journal fields.

``run()`` is the composition root. It keeps the boot order and the supervision, and
it closes everything the worker opened through one ``AsyncExitStack``, in reverse.
A kind's wiring module builds that kind's consumers, handler and closables, and
registers each closable on the stack **the moment it opens it**. A build that fails
part-way therefore still closes what it had opened, and a close that raises skips
none of the closes after it. Before #399 that rule was kept by layout: each resource
was bound before a ``try`` so that one ``finally`` could name it.
"""

import asyncio
import logging
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass, fields
from typing import Any

from co_core.pure.util.blobstore import BlobStore
from co_core_aio.bus import AsyncBusConsumer
from redis.asyncio import Redis

from src.core.config import Settings
from src.storage.sweeper import BlobUsage
from src.worker.aliases import AliasTable
from src.worker.holds import HoldBook
from src.worker.loop import CommandSpec, FailureReporter, Handler, OwnPending
from src.worker.pacing import HostPacer


@dataclass(frozen=True)
class Shared:
    """What every kind may use, one of each per worker.

    One pacer, because an origin's tolerance is one number however it is asked
    (#138). One Redis client, because ``run()`` owns its lifetime. One usage, with
    its ceiling, because fetch and capture write the same disk the sweep measures.
    """

    settings: Settings
    client: Redis
    stop: asyncio.Event
    pacer: HostPacer
    # The held hosts every origin request checks, built whether or not media is on (#390).
    holds: HoldBook
    aliases: AliasTable
    # The temp store, one for every loop that reads or writes it: any state a backend
    # holds — the object store's client pool (#7) — would otherwise be two (CR #18).
    store: BlobStore
    permanent_stores: tuple[BlobStore, ...]
    # One usage for every writer to the temp disk and the sweep that measures it:
    # wired twice, the ceiling would never fire. ``ceiling_bytes`` is ``None`` where
    # nothing measures the store (the object-store backend, #7).
    usage: BlobUsage
    ceiling_bytes: int | None


@dataclass(frozen=True)
class LoopArgs:
    """One ``run_loop``'s own arguments. ``run()`` adds the client and the stop event."""

    consumer: AsyncBusConsumer
    group: str
    settings: Settings
    handler: Handler[Any]
    reporter: FailureReporter[Any]
    spec: CommandSpec[Any, Any]
    own_pending: OwnPending | None = None

    def kwargs(self) -> dict[str, Any]:
        """The arguments by name, shallow: each value is the object built, not a copy."""
        return {field.name: getattr(self, field.name) for field in fields(self)}


@dataclass(frozen=True)
class LoopSpec:
    """A kind's loops, one per consumer, and its fields on the ``worker ready`` line."""

    loops: tuple[LoopArgs, ...]
    ready: Mapping[str, object]


async def close_logged(
    close: Callable[[], Awaitable[None]],
    *,
    logger: logging.Logger,
    message: str,
    **extra: object,
) -> None:
    """Close one thing, logging a failure at WARNING rather than raising it.

    For a close whose failure must not end the shutdown's report: one provider
    writer of several (CR #30), or one of media's seams (#362).
    """
    try:
        await close()
    except Exception as exc:
        logger.warning(message, extra={**extra, "error": f"{type(exc).__name__}: {exc}"})
