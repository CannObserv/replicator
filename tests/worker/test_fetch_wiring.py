"""Fetch's wiring (#95, #104, #216, #298, #399): the guarded client, the loop, the sweep."""

import asyncio
import contextlib
import ssl

import httpx
import pytest

from src.core.config import Settings, get_settings
from src.storage.sweeper import BlobUsage
from src.worker.aliases import AliasTable
from src.worker.egress import (
    RESOLVE_TIMEOUT_SECONDS,
    BodyCeilingTransport,
    CommandScopeTransport,
    GuardedTransport,
)
from src.worker.fetch_wiring import (
    FetchClients,
    build_fetch,
    build_fetch_client,
    fetch_consumer,
    open_fetch_clients,
    sweeper_tasks,
)
from src.worker.holds import HoldBook
from src.worker.loop import FETCH_SPEC
from src.worker.pacing import HostPacer
from src.worker.tls import ChainCompleter, verify_context
from src.worker.wiring import Shared


def _shared(settings, fake_redis, *, store=None, ceiling_bytes=None) -> Shared:
    return Shared(
        settings=settings,
        client=fake_redis,
        stop=asyncio.Event(),
        pacer=HostPacer(settings.min_host_interval_seconds),
        holds=HoldBook(settings.media_holds_dir),
        aliases=AliasTable(bindings={}),
        store=object() if store is None else store,
        permanent_stores=(),
        usage=BlobUsage(),
        ceiling_bytes=ceiling_bytes,
    )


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


async def test_the_fetch_clients_share_one_context_and_are_ours_to_close(monkeypatch):
    """The driver over the guarded client, and the completer on the same context (#298).

    Each is ours to close: the driver never closes an injected client (CR 1), and the
    completer's issuer client is ours too.
    """
    monkeypatch.delenv("REPLICATOR_BLOCKED_DESTINATIONS", raising=False)

    async with contextlib.AsyncExitStack() as stack:
        clients = open_fetch_clients(Settings(), stack)
        fetch_client = clients.fetcher._client

        assert _innermost_ssl_context(fetch_client) is verify_context()
        assert isinstance(clients.completer, ChainCompleter)
        assert clients.completer._context is verify_context()
        assert not fetch_client.is_closed

    assert fetch_client.is_closed
    assert clients.completer._client.is_closed


async def test_the_consumer_reads_the_fetch_group(fake_redis):
    consumer = fetch_consumer(fake_redis, get_settings())
    await consumer.ensure_group(start_id="$")

    (group,) = await fake_redis.xinfo_groups("content.fetch")
    assert group["name"] in (b"replicator.fetch", "replicator.fetch")


def test_the_fetch_loop_wires_the_byte_path(monkeypatch, fake_redis):
    """One store, one usage, one pacer: wired twice, each half would be correct and
    the ceiling would never fire (#7, CR #18)."""
    settings = get_settings()
    store, browser_fetcher, credentials = object(), object(), object()
    shared = _shared(settings, fake_redis, store=store, ceiling_bytes=4096)
    clients = FetchClients(fetcher=object(), completer=object())
    consumer = fetch_consumer(fake_redis, settings)
    seen = {}

    def handler(**kwargs):
        seen.update(kwargs)
        return "the handler"

    monkeypatch.setattr("src.worker.fetch_wiring.build_handler", handler)

    spec = build_fetch(
        consumer, clients, shared, browser_fetcher=browser_fetcher, credentials=credentials
    )

    (loop,) = spec.loops
    assert (loop.consumer, loop.group, loop.spec) == (consumer, "replicator.fetch", FETCH_SPEC)
    assert loop.handler == "the handler"
    assert loop.settings is settings
    assert seen["fetcher"] is clients.fetcher
    assert seen["completer"] is clients.completer
    assert seen["store"] is store
    assert seen["ceiling_bytes"] == 4096
    assert seen["usage"] is shared.usage
    assert seen["pacer"] is shared.pacer
    assert seen["stop"] is shared.stop
    assert seen["client"] is fake_redis
    assert seen["browser_fetcher"] is browser_fetcher
    assert seen["credentials"] is credentials
    assert spec.ready == {"group": "replicator.fetch", "consumer": "replicator-fetch-1"}


def test_no_root_starts_no_sweep(fake_redis):
    """Under the object store the window is a lifecycle rule: no task, not a parked one."""
    assert sweeper_tasks((), _shared(get_settings(), fake_redis)) == ()


async def test_one_sweep_measures_every_root_into_the_shared_usage(
    monkeypatch, fake_redis, tmp_path
):
    """One disk, one ceiling: the captures root rides the same sweep (#189)."""
    shared = _shared(get_settings(), fake_redis)
    roots = (tmp_path / "blobs", tmp_path / "blobs" / "captures")
    seen = {}

    async def sweeper(**kwargs):
        seen.update(kwargs)

    monkeypatch.setattr("src.worker.fetch_wiring.run_sweeper", sweeper)

    (task,) = sweeper_tasks(roots, shared)
    await task

    assert seen["roots"] == roots
    assert seen["usage"] is shared.usage
    assert seen["stop"] is shared.stop
    assert seen["settings"] is shared.settings
