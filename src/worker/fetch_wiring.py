"""Fetch's wiring (#399): the guarded client, the fetch loop, and the temp tree's sweep.

The first command stream, on every host. Its clients are opened onto ``run()``'s
exit stack the moment they exist, so a failure anywhere after closes exactly what
came before (#399). The sweep is here because it is the byte path's other half:
the handler adds to the measured tree, the sweep re-measures it, and the two share
one ``BlobUsage`` through ``Shared`` (#7).
"""

import contextlib
import ssl
from collections.abc import Coroutine
from pathlib import Path
from typing import Any, NamedTuple

import httpx
from co_core_aio.bus import AsyncBusConsumer
from co_core_aio.fetch import AsyncFetchDriver
from redis.asyncio import Redis

from src.core.config import Settings
from src.worker.consumers import build_consumer, consumer_name_for
from src.worker.credentials import FetchCredentialTable
from src.worker.egress import (
    BodyCeilingTransport,
    CommandScopeTransport,
    GuardedTransport,
    blocked_networks,
    never_storing_cookies,
)
from src.worker.handler import BrowserFetch, build_handler
from src.worker.loop import FETCH_SPEC
from src.worker.reporter import build_failure_reporter
from src.worker.retention import run_sweeper
from src.worker.tls import ChainCompleter, verify_context
from src.worker.wiring import LoopArgs, LoopSpec, Shared


def build_fetch_client(
    settings: Settings, *, verify: ssl.SSLContext | bool = True
) -> httpx.AsyncClient:
    """The worker's fetch client, behind the destination guard (#95).

    Built here rather than inside ``AsyncFetchDriver`` because the guard is a
    fact about *this* service's network position, not about the driver three
    services share: ``co_core_aio`` has no business knowing that Replicator sits
    on a tailnet. The driver's no-argument form builds a bare client, so this is
    the seam that makes the guard real — ``tests/worker/test_fetch_wiring.py`` pins that
    the worker uses it.

    ``follow_redirects=True`` matches the client the driver would have built.
    The guard does not need redirects off — it runs per hop, which is the whole
    reason it is a transport — and turning them off would break every issuer
    whose URL redirects for ordinary reasons.

    The range table is parsed here, at boot, before the consumer group is
    joined: a malformed CIDR is a worker that does not start, rather than a
    guard silently holding fewer ranges than the env file claims.

    ⚠ **Passing a transport disables httpx's environment proxies** (CR 4).
    ``AsyncClient`` computes ``allow_env_proxies = trust_env and transport is
    None`` (0.28.1), so ``HTTP_PROXY`` / ``HTTPS_PROXY`` reached the client
    ``AsyncFetchDriver()`` used to build and do not reach this one. Nothing sets
    either variable on this host or in ``deploy/``, so this changes no
    behaviour today — it is recorded because the failure is silent: an operator
    who sets ``HTTPS_PROXY`` in ``/etc/replicator/.env`` expecting egress
    control would get a direct connection and no error. Wiring the proxy back in
    would also mean the guard checked the *proxy's* address rather than the
    origin's, so it is a decision, not an oversight to correct in passing.

    **Inside the guard, the body ceiling** (#104): every hop's body is counted as
    it arrives against ``REPLICATOR_MAX_BLOB_BYTES``, so the driver's
    ``response.content`` can no longer hold more than the handler will keep.
    Inside rather than outside so a refused destination is refused before any
    response exists to count.

    **Outside the guard, the command scope** (#216): each hop reads its command's
    scope, and cookies live there for one command's redirect chain. The client's
    own jar never stores, which is what makes them per command rather than per
    worker. Outermost so a scope refusal costs no DNS lookup.

    **Innermost, the trust store** (#298): ``verify`` is the context the transport
    handshakes with. The worker passes :func:`src.worker.tls.verify_context`, certifi's
    roots plus the vendored Mozilla intermediates; ``True`` is httpx's own certifi
    default, for callers that never handshake.
    """
    return httpx.AsyncClient(
        transport=CommandScopeTransport(
            GuardedTransport(
                BodyCeilingTransport(
                    httpx.AsyncHTTPTransport(verify=verify), max_bytes=settings.max_blob_bytes
                ),
                blocked=blocked_networks(settings.blocked_destination_cidrs),
            )
        ),
        cookies=never_storing_cookies(),
        follow_redirects=True,
    )


class FetchClients(NamedTuple):
    """What the fetch handler holds open: the driver, and the AIA completer."""

    fetcher: AsyncFetchDriver
    completer: ChainCompleter


def open_fetch_clients(settings: Settings, stack: contextlib.AsyncExitStack) -> FetchClients:
    """The fetch driver over the guarded client, and the completer, each on ``stack``.

    One driver for the worker's lifetime, not one per message: it wraps an
    httpx.AsyncClient whose connection pool is the point, and a per-message
    driver would open and discard a pool per fetch.

    **The client is ours to close, and the driver will not do it** (CR 1).
    ``AsyncFetchDriver`` closes its client only when it built it —
    ``_owns_client`` is False the moment one is injected — so ``fetcher.aclose()``
    is a no-op for this client and the pool would leak. Closed after the
    driver, not instead of it: aclose() is idempotent and a future co-core
    that does own an injected client must not find this one already closed
    out from under it.

    The completer is on the *same* context (#298): an intermediate it learns from a
    leaf's AIA URL is only useful in the store the fetch transport handshakes with.
    Its issuer client is ours too.
    """
    fetch_client = build_fetch_client(settings, verify=verify_context())
    stack.push_async_callback(fetch_client.aclose)
    fetcher = AsyncFetchDriver(fetch_client)
    stack.push_async_callback(fetcher.aclose)
    completer = ChainCompleter(
        verify_context(), blocked=blocked_networks(settings.blocked_destination_cidrs)
    )
    stack.push_async_callback(completer.aclose)
    return FetchClients(fetcher=fetcher, completer=completer)


def fetch_consumer(client: Redis, settings: Settings) -> AsyncBusConsumer:
    """The fetch group's consumer, built on every host."""
    return build_consumer(client, settings)


def build_fetch(
    consumer: AsyncBusConsumer,
    clients: FetchClients,
    shared: Shared,
    *,
    browser_fetcher: BrowserFetch | None,
    credentials: FetchCredentialTable,
) -> LoopSpec:
    """The fetch loop: fetch → fingerprint → temp store → ``blob_available``."""
    settings, client = shared.settings, shared.client
    loop = LoopArgs(
        consumer=consumer,
        # The same value build_consumer used — threaded explicitly so the
        # PEL the ceiling reads is provably the one the consumer acks against.
        group=settings.consumer_group,
        settings=settings,
        handler=build_handler(
            fetcher=clients.fetcher,
            store=shared.store,
            # None where nothing measures the store (#7): see ``Shared``.
            ceiling_bytes=shared.ceiling_bytes,
            client=client,
            settings=settings,
            usage=shared.usage,
            # Shared with capture (#138). Its numbers come from the
            # *same* map the policy reader writes to (#19), as a bound
            # method so the byte path never learns there is a stream
            # behind it: two maps would both be individually correct and
            # the policies would never reach the pacer.
            pacer=shared.pacer,
            # The same held hosts capture and media obey (#390), media on or off.
            holds=shared.holds,
            # The same stop event the loop and the sweeper ride, so a
            # handler waiting out a politeness window does not hold a
            # SIGTERM for it (#12).
            stop=shared.stop,
            # render="browser" (#63). None: parked, never fetched over HTTP.
            browser_fetcher=browser_fetcher,
            credentials=credentials,
            completer=clients.completer,
        ),
        # The other outcome of a command, on the same stream: an issuer
        # closes a pending entry off one consumer group either way (#9,
        # co-core cannobserv#270).
        reporter=build_failure_reporter(client=client),
        # Which command stream this loop is: the payload type it accepts,
        # its dedupe namespace, its journal label, and how it builds a
        # failure report. A second loop over content.replicate is another
        # run_loop with another spec, not another module (#29).
        spec=FETCH_SPEC,
    )
    # One name per group since #77 — there is no single process-wide consumer name
    # any more, and these are what an operator matches against XINFO output.
    ready = {
        "group": settings.consumer_group,
        "consumer": consumer_name_for(settings, settings.consumer_group),
    }
    return LoopSpec(loops=(loop,), ready=ready)


def sweeper_tasks(roots: tuple[Path, ...], shared: Shared) -> tuple[Coroutine[Any, Any, None], ...]:
    """The retention sweep over ``roots``, or nothing when there are none.

    Retention is a task only over a filesystem. Under the object-store backend
    the window is a bucket lifecycle rule and there is no root, so the sweep is
    not started rather than started and made to do nothing — a parked no-op task
    would still be a second thing that can end the worker. One sweep for every
    root: one disk, one ceiling (#189).
    """
    if not roots:
        return ()
    return (
        run_sweeper(roots=roots, settings=shared.settings, usage=shared.usage, stop=shared.stop),
    )
