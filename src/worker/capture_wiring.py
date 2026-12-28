"""Capture's wiring (#138, #63, #399): the browser it shares with a browser fetch, and its loop.

Three steps, each at its place in ``run()``'s boot order:

1. :func:`capture_consumer`, beside every other group's consumer. ``run()`` creates
   the group at ``0`` with the others, so a browser that cannot start skips nothing.
2. :func:`prepare_browser`, after the groups: the one renderer, launched once, when
   capture or a browser fetch wants it. One instance for both, because its lock is
   what keeps one browser at a time in the shared cgroup.
3. :func:`build_capture`, the loop: only when the group is on and the browser started.
"""

import asyncio
from collections.abc import Callable, Mapping
from dataclasses import dataclass

from co_core.pure.util.blobstore import BlobStore
from co_core_aio.bus import AsyncBusConsumer
from redis.asyncio import Redis

from src.core.config import Settings
from src.core.logging import get_logger
from src.worker.browser import (
    SHELL_INSTALL_DOC,
    BrowserRuntime,
    PlaywrightRenderer,
    Renderer,
    RuntimeUnavailableError,
)
from src.worker.browser_cgroup import BrowserCgroup
from src.worker.browser_fetch import BrowserFetcher
from src.worker.capture import build_capture_handler
from src.worker.capture_reporter import build_capture_reporter, build_captured_publisher
from src.worker.consumers import build_consumer, consumer_name_for
from src.worker.egress import DestinationGuard, blocked_networks
from src.worker.loop import CAPTURE_SPEC
from src.worker.wiring import LoopArgs, LoopSpec, Shared

logger = get_logger(__name__)


def capture_consumer(client: Redis, settings: Settings, *, topic: str) -> AsyncBusConsumer | None:
    """The capture group's consumer (#138), **only when an operator turned it on**.

    No consumer means no group, so no ``XGROUP CREATE … MKSTREAM`` on a broker that
    may not grant the stream: that refusal does not retry, and would stop the worker.
    """
    if not settings.capture_enabled:
        return None
    return build_consumer(client, settings, topic=topic, group=settings.capture_consumer_group)


@dataclass(frozen=True)
class Browser:
    """The one renderer, or ``None``; a browser fetch's fetcher over it; what each user got."""

    renderer: Renderer | None
    fetcher: BrowserFetcher | None
    ready: Mapping[str, object]


async def prepare_browser(settings: Settings, *, capture: bool) -> Browser:
    """Launch the browser once if capture or a browser fetch wants it (#138, #63).

    ``capture`` is whether the capture group is on. A browser fetch with no browser is
    parked, never fetched over HTTP; capture with none has its group and no loop.
    """
    renderer = (
        await prepare_renderer(settings) if capture or settings.browser_fetch_enabled else None
    )
    fetcher = (
        BrowserFetcher(
            renderer,
            default_wait_seconds=settings.capture_max_wait_seconds,
            max_bytes=settings.max_blob_bytes,
        )
        if settings.browser_fetch_enabled and renderer is not None
        else None
    )
    return Browser(
        renderer=renderer,
        fetcher=fetcher,
        ready={
            # Whether this worker renders captures (#138). "unavailable": the group
            # exists and nothing consumes it (the CRITICAL in prepare_renderer).
            "capture": _browser_state(capture, renderer),
            # Whether a render="browser" fetch has a browser here (#63). Anything but
            # "enabled" parks such a command, never HTTP.
            "browser_fetch": _browser_state(settings.browser_fetch_enabled, renderer),
        },
    )


def build_capture(
    consumer: AsyncBusConsumer | None,
    browser: Browser,
    shared: Shared,
    *,
    store: Callable[[], BlobStore],
) -> LoopSpec | None:
    """The capture loop, when the group is on and the browser started; ``None`` when off.

    Fetch's pacer, holds, usage and ceiling: a capture is an origin request on the same disk.
    **Not fetch's store** (#189): ``store`` gives the captures temp tier, so every
    capture byte lands in the captures bucket, or the local captures root. Called only
    when the loop is built, as it always was. Without a browser
    the group's names are still on the ``worker ready`` line, since the group exists.
    """
    if consumer is None:
        return None
    settings, client = shared.settings, shared.client
    loops = (
        ()
        if browser.renderer is None
        else (
            LoopArgs(
                consumer=consumer,
                group=settings.capture_consumer_group,
                settings=settings,
                handler=build_capture_handler(
                    renderer=browser.renderer,
                    store=store(),
                    settings=settings,
                    pacer=shared.pacer,
                    holds=shared.holds,
                    usage=shared.usage,
                    ceiling_bytes=shared.ceiling_bytes,
                    complete=build_captured_publisher(client=client),
                    stop=shared.stop,
                ),
                reporter=build_capture_reporter(client=client),
                spec=CAPTURE_SPEC,
            ),
        )
    )
    ready = {
        "capture_group": settings.capture_consumer_group,
        "capture_consumer": consumer_name_for(settings, settings.capture_consumer_group),
    }
    return LoopSpec(loops=loops, ready=ready)


# Where an operator is sent when the browser cannot start: the delegated cgroup
# and any launch error. A missing shell goes to SHELL_INSTALL_DOC instead (#240).
CAPTURE_RUNBOOK = "docs/plans/2026-10-25-viewport-capture-runbook.md"
# Bounds boot's one launch. The launch itself is bounded inside at 30 s; this
# covers the driver's start and the close as well.
PREFLIGHT_TIMEOUT_SECONDS = 60.0


def build_renderer(settings: Settings, guard: DestinationGuard) -> PlaywrightRenderer:
    """The confined renderer capture and a browser fetch share (#138, #63).

    The pinned shell, its cgroup, the egress guard.

    ``BrowserCgroup.prepare`` writes the delegated subtree's limits here, at boot,
    so an undelegated unit is found before a command is read.
    ``REPLICATOR_CAPTURE_CGROUP=off`` skips it: the dev escape, never a host's.
    """
    cgroup = (
        BrowserCgroup.prepare(memory_max=settings.capture_memory_max_bytes)
        if settings.capture_cgroup
        else None
    )
    if cgroup is None:
        logger.warning(
            "the browser renders without a cgroup — no memory cap, no group-kill",
            extra={"detail": "REPLICATOR_CAPTURE_CGROUP=off is for dev runs only"},
        )
    return PlaywrightRenderer(BrowserRuntime(settings.playwright_browsers_path, cgroup), guard)


async def prepare_renderer(settings: Settings) -> PlaywrightRenderer | None:
    """Build the renderer and launch it once; ``None`` if the browser cannot start.

    One instance for capture and a browser fetch (#63): its lock is what keeps one
    browser at a time in the shared cgroup, so two instances would defeat it.

    A failure degrades the browser's users alone (#138 design, operator call 4): the
    capture group is already ensured, so no command is skipped; a browser fetch is
    parked, never fetched over HTTP; fetch, replicate and persist keep running. The
    ``CRITICAL`` line's ``runbook`` names where to look: DEPLOYMENT's shell section
    for a missing shell, the capture runbook for anything else (#240). Broker's
    undelivered-age probe is the alarm on a capture backlog.
    """
    guard = DestinationGuard(blocked=blocked_networks(settings.blocked_destination_cidrs))
    try:
        renderer = build_renderer(settings, guard)
        async with asyncio.timeout(PREFLIGHT_TIMEOUT_SECONDS):
            await renderer.preflight()
    except Exception as exc:
        logger.critical(
            "the browser could not start: capture and browser fetch are unavailable",
            extra={"error": f"{type(exc).__name__}: {exc}", "runbook": _runbook_for(exc)},
        )
        return None
    return renderer


def _runbook_for(exc: Exception) -> str:
    """The doc a failed preflight sends the operator to (#240).

    ``RuntimeUnavailableError`` is raised for one cause, a missing shell, which the
    deploy installs. The runbook still owns the cgroup and every other launch error.
    """
    return SHELL_INSTALL_DOC if isinstance(exc, RuntimeUnavailableError) else CAPTURE_RUNBOOK


def _browser_state(enabled: bool, renderer: Renderer | None) -> str:
    """A browser user's word on the ``worker ready`` line: off, on, or wanted and absent."""
    if not enabled:
        return "disabled"
    return "enabled" if renderer is not None else "unavailable"
