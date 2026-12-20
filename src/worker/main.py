"""Bus consumer entry point — the primary Replicator process.

Consumes ``content.fetch`` commands from the Redis change bus. See
``docs/plans/2026-06-25-replicator-mvp-design.md``.

This module is wiring: client lifetime, consumer group, signal handling. The
consume path itself lives in ``src.worker.loop``, and the fetch → fingerprint →
temp-store → ``blob_available`` work behind that module's handler seam lives in
``src.worker.handler``.

Bus clients are **injection-only** — the co-core driver never opens or closes the
``redis.asyncio.Redis`` client, so this module owns one for the worker lifetime
and closes it on the way out.
"""

import asyncio
import functools
import shutil
import signal
import ssl
import stat
import time
from collections.abc import Awaitable, Callable, Coroutine
from pathlib import Path
from typing import Any, NamedTuple

import httpx
from co_core.pure.adapters.bus import streams
from co_core.pure.util.blobstore import BlobStore
from co_core_aio.bus import AsyncBusConsumer
from co_core_aio.fetch import AsyncFetchDriver
from co_core_aio.gcs import AsyncGcsDriver
from co_core_sync.drivers.blobstore import GcsBlobStore, ensure_directory
from google.cloud import storage
from google.oauth2 import service_account
from redis.asyncio import Redis

from src.core.bus_client import build_bus_client
from src.core.config import (
    CAPTURE_KEPT_PREFIX,
    CAPTURE_TEMP_PREFIX,
    Settings,
    get_settings,
)
from src.core.logging import configure_logging, get_logger
from src.storage.local_store import SweepSafeLocalBlobStore
from src.storage.sweeper import BlobUsage
from src.worker.aliases import AliasTable, load_alias_table
from src.worker.browser import (
    SHELL_INSTALL_DOC,
    BrowserRuntime,
    PlaywrightRenderer,
    Renderer,
    RuntimeUnavailableError,
)
from src.worker.browser_cgroup import BrowserCgroup, CgroupUnavailableError, claim_worker_memory_low
from src.worker.browser_fetch import BrowserFetcher
from src.worker.capture import build_capture_handler
from src.worker.capture_reporter import build_capture_reporter, build_captured_publisher
from src.worker.checkout import checkout_refusal
from src.worker.credentials import load_fetch_credentials
from src.worker.egress import (
    BodyCeilingTransport,
    CommandScopeTransport,
    DestinationGuard,
    GuardedTransport,
    blocked_networks,
    never_storing_cookies,
)
from src.worker.handler import build_handler
from src.worker.loop import (
    CAPTURE_SPEC,
    FETCH_SPEC,
    MEDIA_SPEC,
    PERSIST_SPEC,
    REPLICATE_SPEC,
    OwnPending,
    retry_at_boot,
    run_loop,
)
from src.worker.media import STARTED_MARKER, Analysis, Tools, build_media_handler
from src.worker.media_fetch import HoldBook, MediaFetcher
from src.worker.media_reporter import build_media_publisher, build_media_reporter
from src.worker.media_store import ChunkedWriter, Copier, SeedIndex
from src.worker.media_tools import tool_versions
from src.worker.pacing import HostPacer
from src.worker.persist import StoreFamily, build_persist_handler
from src.worker.persist_reporter import build_persist_reporter, build_persisted_publisher
from src.worker.policy import (
    FetchPolicyMap,
    build_policy_reader,
    replay_policies,
    run_policy_reader,
)
from src.worker.replicate import build_replicate_handler
from src.worker.replicate_reporter import build_completion_publisher, build_replicate_reporter
from src.worker.reporter import build_failure_reporter
from src.worker.retention import run_sweeper
from src.worker.tls import ChainCompleter, verify_context

logger = get_logger(__name__)

# Signals that mean "stop taking new work". SIGINT is included so an interactive
# Ctrl-C drains the same way systemd's SIGTERM does.
_STOP_SIGNALS = (signal.SIGTERM, signal.SIGINT)


def build_fetch_client(
    settings: Settings, *, verify: ssl.SSLContext | bool = True
) -> httpx.AsyncClient:
    """The worker's fetch client, behind the destination guard (#95).

    Built here rather than inside ``AsyncFetchDriver`` because the guard is a
    fact about *this* service's network position, not about the driver three
    services share: ``co_core_aio`` has no business knowing that Replicator sits
    on a tailnet. The driver's no-argument form builds a bare client, so this is
    the seam that makes the guard real — ``tests/worker/test_main.py`` pins that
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


def warn_if_unreachable(blob_dir: Path) -> None:
    """Say so when the blob root cannot be traversed by another service.

    A pre-existing directory keeps whatever mode its operator gave it — the
    store deliberately does not widen what it did not create. The cost of that
    choice is a misconfiguration with no local symptom: blobs store fine, the
    fact publishes fine, and the failure appears in *another repo* as a
    ``blob_uri`` nothing can open. This is the one place it can be noticed.

    Every level is checked, not just the leaf. Traversal needs ``+x`` on the
    whole chain, and the likeliest shape of the mistake is precisely a split
    one: an operator pre-creates ``/var/lib/replicator`` restrictively and lets
    the worker create ``blobs/`` underneath, giving 0700 over 0755 and a leaf
    whose own mode looks fine.

    A warning rather than a failure: a single-user deployment where nothing else
    reads the blobs is legitimate, and the operator may mean it. For the same
    reason the check is total — a diagnostic that cannot complete must never be
    the thing that stops the boot, so an unstatable ancestor is reported and
    swallowed rather than raised.
    """
    try:
        blocked = _unreachable_levels(blob_dir)
    except OSError as exc:
        logger.warning(
            "could not check whether the blob directory is reachable",
            extra={"blob_dir": str(blob_dir), "errno": exc.errno},
        )
        return
    if not blocked:
        return
    logger.warning(
        "blob directory is not traversable by other services",
        extra={
            "blob_dir": str(blob_dir),
            # Every blocking level, because fixing only the innermost leaves the
            # blob just as unreachable as before.
            "blocked_at": {str(level): oct(mode) for level, mode in blocked},
            "detail": "blob_uri will be announced on content.blobs but cannot be opened",
        },
    )


def preflight_object_store(store: GcsBlobStore, settings: Settings) -> None:
    """Fail the boot if the temp bucket is not there to be written to (#7).

    The object-store counterpart of ``ensure_directory`` — asked at startup for
    the same reason: a storage misconfiguration whose only other symptom is a
    ``blob_uri`` nobody can open in *another repo* has to fail here, loudly,
    rather than at the first command.

    Deliberately stricter than ``warn_if_unreachable``, which only warns. That
    check tolerates its own failure because a single-user deployment where
    nothing else reads the blobs is a legitimate configuration an operator may
    have meant. A bucket this worker cannot reach has no such reading — there is
    no deployment in which storing to an absent bucket is what somebody wanted.

    What ``GcsBlobStore.preflight`` actually proves is narrower than "usable":
    the credentials resolve, the bucket resolves, and this identity may read it.
    Write access is left to the first ``store`` and to the grant — see that
    method for why a probe object would be a bad trade.

    **What it does not check is consumer read access**, and that is the honest
    limit of it. The coupling #7 removes was a filesystem one and what replaces
    it is an IAM grant on each consumer's service account — auditable, and
    host-independent, but not visible from here. ``warn_if_unreachable`` could at
    least walk the ancestors; this cannot ask Google whether a consumer may read.
    The grant is verified where it is made (docs/INFRASTRUCTURE.md), not at this
    boot.
    """
    try:
        store.preflight()
    except Exception as exc:
        logger.error(
            "temp blob bucket is not usable",
            extra={
                "blob_bucket": settings.blob_bucket,
                "blob_prefix": settings.blob_prefix,
                "error": f"{type(exc).__name__}: {exc}",
            },
        )
        raise


def build_permanent_stores(settings: Settings) -> tuple[BlobStore, ...]:
    """The permanent store, if this host reads one, preflighted (#114).

    **Touch stays off** — the shared store's default, and the only safe one: the
    permanent writer holds no ``update``, and a permanent object has no retention
    clock to move. A bucket that does not answer fails the boot, like the temp
    bucket (``preflight_object_store``) and for the same reason: reading from an
    absent bucket is never what an operator meant, and the symptom otherwise is
    every late publication refused ``invalid_source``, in Archiver's journal.
    """
    if not settings.permanent_bucket:
        return ()
    store = GcsBlobStore(settings.permanent_bucket, timeout_seconds=settings.blob_timeout_seconds)
    try:
        store.preflight()
    except Exception as exc:
        logger.error(
            "permanent blob bucket is not usable",
            extra={
                "permanent_bucket": settings.permanent_bucket,
                "error": f"{type(exc).__name__}: {exc}",
            },
        )
        raise
    logger.info(
        "reading persisted blobs from a permanent store",
        extra={"permanent_bucket": settings.permanent_bucket},
    )
    return (store,)


# The captures root under the ``local`` backend (#189): beside the raw shards,
# never one of them — two characters would make it a shard the raw sweep reaps.
LOCAL_CAPTURES_DIR = "captures"


class CaptureStores(NamedTuple):
    """Where captures land and are kept on this host (#189, archiver#380 D4).

    ``temp`` is what the capture handler writes, or ``None`` on an object-store
    host with no capture bucket (where the settings refuse capture). ``kept`` is
    the captures family's kept store, or ``None`` with no capture bucket.
    """

    temp: BlobStore | None
    kept: BlobStore | None

    @property
    def family(self) -> StoreFamily | None:
        """Persist's captures family, when both tiers exist."""
        if self.temp is None or self.kept is None:
            return None
        return StoreFamily(temp=self.temp, kept=self.kept)

    def writer(self) -> BlobStore:
        """The store capture writes, which the settings guarantee wherever it is on.

        Raised rather than passed on as ``None``: a broken guarantee would
        otherwise surface mid-capture as an ``AttributeError``, closed as
        ``handler_error``, instead of at the boot that wired it.
        """
        if self.temp is None:
            raise RuntimeError(
                "capture is on with no captures store — the settings must refuse this "
                "(REPLICATOR_CAPTURE_BUCKET under gcs)"
            )
        return self.temp

    @property
    def refused(self) -> tuple[BlobStore, ...]:
        """Replicate's refused sources: every captures store this host has."""
        return tuple(store for store in self if store is not None)


def build_capture_stores(settings: Settings, blob_dir: Path | None) -> CaptureStores:
    """The captures stores, apart from every raw one, preflighted (#189).

    **Every capture byte in the captures bucket, and no raw one**: the temp tier
    under ``temp/`` with touch on (its lifecycle rule reads ``customTime``, and
    the grant's ``update`` is conditioned to that prefix), the kept tier under
    co-core's default prefix with touch off (append-only, no ``update``).

    Under ``local`` the temp tier is its own root, ``<blob_dir>/captures``, so a
    capture's ``file://`` URI is never a raw blob's and persist can route it. The
    directory is made only while capture is on; the store always exists, and a
    URI under a missing root simply does not.
    """
    bucket = settings.capture_bucket
    temp: BlobStore | None = None
    kept: BlobStore | None = None
    if blob_dir is not None:
        root = blob_dir / LOCAL_CAPTURES_DIR
        if settings.capture_enabled:
            try:
                ensure_directory(root)
            except OSError as exc:
                logger.error(
                    "capture directory is not usable",
                    extra={"capture_dir": str(root), "errno": exc.errno},
                )
                raise
        temp = SweepSafeLocalBlobStore(root, touch_on_rereference=True)
    elif bucket:
        temp = GcsBlobStore(
            bucket,
            prefix=CAPTURE_TEMP_PREFIX,
            timeout_seconds=settings.blob_timeout_seconds,
            touch_on_rereference=True,
        )
    if not bucket:
        return CaptureStores(temp=temp, kept=None)
    kept = GcsBlobStore(
        bucket, prefix=CAPTURE_KEPT_PREFIX, timeout_seconds=settings.blob_timeout_seconds
    )
    # One bucket, so one listing proves it for both tiers.
    try:
        kept.preflight()
    except Exception as exc:
        logger.error(
            "capture bucket is not usable",
            extra={"capture_bucket": bucket, "error": f"{type(exc).__name__}: {exc}"},
        )
        raise
    logger.info(
        "storing captures in their own bucket",
        extra={
            "capture_bucket": bucket,
            # Each is repeated by the provisioning, where nothing here can check
            # it: `temp/` by the lifecycle rule's matchesPrefix and the IAM
            # condition, `blobs` by Archiver's kept-location derivation.
            "capture_temp_prefix": None if blob_dir is not None else CAPTURE_TEMP_PREFIX,
            "capture_kept_prefix": CAPTURE_KEPT_PREFIX,
            "capture_dir": None if blob_dir is None else str(blob_dir / LOCAL_CAPTURES_DIR),
            "blob_ttl_seconds": settings.blob_ttl_seconds,
            "detail_lifecycle": (
                "the temp tier is reaped by a daysSinceCustomTime rule scoped to temp/; "
                "an unscoped rule would reach kept captures"
            ),
        },
    )
    return CaptureStores(temp=temp, kept=kept)


def _unreachable_levels(blob_dir: Path) -> list[tuple[Path, int]]:
    """Every level from ``blob_dir`` up that denies traversal, with its mode."""
    resolved = blob_dir.resolve()
    chain = (resolved, *resolved.parents)
    levels = [(level, stat.S_IMODE(level.stat().st_mode)) for level in chain]
    # Group- or other-executable is what lets a reader traverse; without either,
    # only this process's own user can reach anything below.
    return [(level, mode) for level, mode in levels if not mode & 0o011]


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


def load_credentials(path: str) -> object:
    """The service-account identity a binding's ``credentials_file`` names (#114).

    Read at boot, beside the default ADC resolution the other writers do, so a
    key file is opened here and nowhere on the consume path. The storage client
    scopes these credentials itself, so none are asked for here.
    """
    return service_account.Credentials.from_service_account_file(path)


def _writable_gcs_bindings(aliases: AliasTable):
    """Each ``gcs`` binding this code may build a writer for (#52), refusals logged.

    Shared by replicate's writers and media's (#362), so the release check has one
    site. Asked at the first ``gcs`` binding rather than at the top: a worker with
    nothing provisioned — every host's posture until an operator writes an alias
    table, this VM's until #86 — has no write to ask about, and a dev worker's
    override warning would be noise. Asked once for the table, because the answer
    cannot differ between two bindings read in the same process.
    """
    refusal: str | None = None
    asked = False
    for alias, binding in aliases.bindings.items():
        if binding.provider != "gcs":
            continue
        if not asked:
            refusal, asked = checkout_refusal(), True
        if refusal is not None:
            logger.error(
                "refusing to build a provider writer — this code is not a release",
                extra={
                    "alias": alias,
                    "provider": binding.provider,
                    "refusal": refusal,
                    "detail": (
                        "commands naming it are refused provider_disabled; "
                        "set REPLICATOR_ALLOW_ANY_CHECKOUT=1 to build it anyway"
                    ),
                },
            )
            continue
        yield alias, binding


def build_writers(aliases: AliasTable) -> dict[str, AsyncGcsDriver]:
    """One provider writer per provisioned binding, keyed **by alias** (#29).

    By alias and not by provider (CR #26): ``AsyncGcsDriver`` takes a bucket in
    its constructor and never sees another, so a driver *is* a bucket and the key
    has to be whatever selects one. Keyed by provider, two ``gcs`` bindings
    collapsed onto a single entry — the surviving driver served both aliases, so
    a command could land in a bucket its binding never named, outside the T3 root
    the destination guard had just checked. The loser was also dropped on the
    floor with its HTTP session open, because shutdown iterates this dict.

    **A binding that cannot be built is skipped, not raised** (CR #29).
    ``storage.Client()`` resolves ADC in the constructor, so an expired key file
    or a revoked SA raises here — and ``load_alias_table`` promises in as many
    words that a replicate misconfiguration must not take down a worker whose
    actual job is ``content.fetch``. Skipping keeps that true: the alias has no
    writer, so the handler refuses it ``provider_disabled``, which is both
    accurate and the reason whose remedy is the operator act that fixes it. Per
    binding rather than all-or-nothing, the same shape ``load_alias_table`` uses
    for one unusable entry in a readable table.

    **And code that is not a release builds no writer at all** (#52, #151).
    ``replicator.service`` runs a release the deploy built from a CI-green main
    commit; a dev worker started with ``uv run python -m src.worker.main`` runs a
    checkout and inherits, per AGENTS.md's own shell snippet, the production ADC
    and the production alias table. Refused the same way an unbuildable driver
    is — skipped and logged, never raised — so the fetch path is untouched and the
    handler's reason stays ``provider_disabled``. ``REPLICATOR_ALLOW_ANY_CHECKOUT=1``
    is the override, read in ``src/worker/checkout.py``.
    """
    writers: dict[str, AsyncGcsDriver] = {}
    for alias, binding in _writable_gcs_bindings(aliases):
        try:
            # Its own identity if the binding names one, else ADC (#114). A key
            # that will not load skips the writer like any unbuildable driver —
            # never a fallback to ADC, which would put the worker's account
            # behind the bucket this binding asked to keep it away from.
            if binding.credentials_file:
                credentials = load_credentials(binding.credentials_file)
                writers[alias] = AsyncGcsDriver(binding.bucket, credentials=credentials)
            else:
                writers[alias] = AsyncGcsDriver(binding.bucket)
        except Exception as exc:
            logger.error(
                "could not build a provider writer — this alias will be refused",
                extra={
                    "alias": alias,
                    "provider": binding.provider,
                    "credentials_file": binding.credentials_file,
                    "error": f"{type(exc).__name__}: {exc}",
                    "detail": "commands naming it are refused provider_disabled",
                },
            )
    return writers


def build_media_writers(
    aliases: AliasTable, settings: Settings, stop: asyncio.Event
) -> dict[str, ChunkedWriter]:
    """One chunked writer per writable ``gcs`` binding, keyed by alias (#362).

    Not replicate's ``AsyncGcsDriver``: that uploads a whole object in one call, and a
    12 GiB ``full`` would hold a SIGTERM for the whole upload. ``ChunkedWriter`` checks
    ``stop`` between chunks. Skipped and logged per binding on the same terms as
    :func:`build_writers` — release check included — so an alias with no writer is
    refused ``provider_disabled``. Blocking (``storage.Client()`` resolves ADC), at
    boot only, for the reason ``build_writers`` gives.
    """
    writers: dict[str, ChunkedWriter] = {}
    for alias, binding in _writable_gcs_bindings(aliases):
        try:
            if binding.credentials_file:
                gcs = storage.Client(credentials=load_credentials(binding.credentials_file))
            else:
                gcs = storage.Client()
            writers[alias] = ChunkedWriter(
                gcs.bucket(binding.bucket),
                chunk_bytes=settings.media_upload_chunk_bytes,
                # One chunk is one object-store operation, so the timeout the unit's
                # stop budget already carries (STORAGE.md), not replicate's 120 s.
                timeout_seconds=settings.blob_timeout_seconds,
                stop=stop,
            )
        except Exception as exc:
            logger.error(
                "could not build a media writer — this alias will be refused",
                extra={
                    "alias": alias,
                    "provider": binding.provider,
                    "credentials_file": binding.credentials_file,
                    "error": f"{type(exc).__name__}: {exc}",
                    "detail": "media commands naming it are refused provider_disabled",
                },
            )
    return writers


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


def install_signal_handlers(stop: asyncio.Event) -> None:
    """Route SIGTERM/SIGINT to ``stop`` instead of killing the loop mid-message.

    Setting an event rather than cancelling means the in-flight message finishes
    and acks; a cancelled handler would leave it in the PEL for a stale-claim
    round-trip that a clean restart has no reason to need.
    """
    loop = asyncio.get_running_loop()
    for sig in _STOP_SIGNALS:
        loop.add_signal_handler(sig, stop.set)


def remove_signal_handlers() -> None:
    """Restore default signal disposition (mirrors ``install_signal_handlers``)."""
    loop = asyncio.get_running_loop()
    for sig in _STOP_SIGNALS:
        loop.remove_signal_handler(sig)


async def _run_until_first_exit(
    *coroutines: Coroutine[Any, Any, None], stop: asyncio.Event
) -> None:
    """Run the worker's tasks together; the first to finish winds down the rest.

    The consume loop and the retention sweep are peers here rather than a task
    and a background chore. Either finishing means the worker is done: a clean
    return is SIGTERM having set ``stop``, and a raise is a failure the unit
    should restart through — the loop re-raises only after
    ``REPLICATOR_MAX_CONSECUTIVE_CYCLE_FAILURES``, and ``run_sweeper`` absorbs a
    failed sweep, so anything escaping either is worth an exit.

    The wind-down is bounded by the slowest in-flight step — a handler, or a tree
    walk that ``asyncio.to_thread`` puts beyond cancellation anyway — which is
    what ``TimeoutStopSec`` covers.

    Exactly one failure can be raised, and every other one is logged. The raised
    one comes from a task that ended the wait, because that is the failure
    explaining why the worker is going down; a shutdown-ordering error raised
    over it would bury the cause. When several end it together the **first
    argument wins**, deliberately — the consume loop is passed first, and its
    failure is the more explanatory of the two — so reordering the arguments
    changes which error the unit reports. But nothing may be *dropped*:
    ``asyncio.wait`` returns every task that completed in the same pass, not
    just the first, so a simultaneous pair leaves no survivor to log and the
    loser's traceback would reach the journal only as asyncio's detached
    "Task exception was never retrieved", if at all.
    """
    tasks = [asyncio.create_task(coroutine) for coroutine in coroutines]
    try:
        done, _ = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
    except BaseException:
        # Shutdown cancelled the wait itself. The tasks are still ours to tidy
        # up: leaving them pending surfaces as "Task was destroyed but it is
        # pending" at interpreter exit, with the real cause already gone.
        #
        # A second cancellation arriving during the gather below would propagate
        # from it and replace the cause being re-raised. Accepted: systemd sends
        # one SIGTERM and then SIGKILL, and SIGKILL is not deliverable as a
        # Python exception at all, so there is no second cancel to guard against.
        for task in tasks:
            task.cancel()
        _log_shutdown_failures(await asyncio.gather(*tasks, return_exceptions=True))
        raise
    stop.set()
    # Asked to stop rather than cancelled, then awaited: a cancelled consume loop
    # would abandon a message mid-handler for a stale-claim round-trip a clean
    # restart has no reason to need.
    results = await asyncio.gather(*tasks, return_exceptions=True)
    failure = _exit_failure(tasks, results, among=done)
    _log_shutdown_failures([result for result in results if result is not failure])
    if failure is not None:
        raise failure


def _exit_failure(
    tasks: list[asyncio.Task[None]],
    results: list[BaseException | None],
    *,
    among: set[asyncio.Task[None]],
) -> BaseException | None:
    """The failure to raise: the first one from a task that ended the wait.

    "First" is by argument order, not by completion time — see
    ``_run_until_first_exit``. Ties are common: both tasks watch one stop event.
    """
    for task, result in zip(tasks, results, strict=True):
        if task in among and isinstance(result, BaseException):
            return result
    return None


def _log_shutdown_failures(results: list[BaseException | None]) -> None:
    """Report every failure that is not the one being raised.

    ``CancelledError`` is skipped: that is shutdown working, not failing.
    """
    for result in results:
        if isinstance(result, BaseException) and not isinstance(result, asyncio.CancelledError):
            logger.error(
                "a worker task failed while shutting down",
                extra={"error": f"{type(result).__name__}: {result}"},
                exc_info=result,
            )


def _prepare_storage(settings: Settings) -> tuple[BlobStore, Path | None]:
    """Build the blob store this deployment is configured for, and provision it.

    Returns the local root alongside the store, or ``None`` under the
    object-store backend — which is how the caller knows *not* to run the three
    things that only make sense over a filesystem: creating the directory,
    warning about its traversal modes, and sweeping it.

    Splitting the two backends here rather than inside the store keeps the
    difference where an operator's configuration lives. Everything downstream
    takes a ``BlobStore`` and cannot tell which one it got, which is the property
    #7 is for.
    """
    if settings.blob_backend == "gcs":
        store = GcsBlobStore(
            settings.blob_bucket,
            prefix=settings.blob_prefix,
            timeout_seconds=settings.blob_timeout_seconds,
            # The temp tier's shape, and **not the shared store's default**
            # (#114, cannobserv#475): the lifted store serves an append-only
            # permanent tier too, whose writer holds no `update`, so touching
            # is opt-in. Off, it stamps no `customTime` at create either — the
            # bucket's `daysSinceCustomTime` rule then never matches and every
            # store still succeeds. `tests/worker/test_main.py` pins this.
            touch_on_rereference=True,
        )
        preflight_object_store(store, settings)
        logger.info(
            "storing blobs in an object store",
            extra={
                "blob_bucket": settings.blob_bucket,
                "blob_prefix": settings.blob_prefix,
                # The horizon this worker will publish on every blob_available,
                # logged beside the bucket because the thing that actually reaps
                # is a lifecycle rule configured somewhere this process cannot
                # see (CR #11). Nothing keeps the two in step, and a rule shorter
                # than this number announces a window the bucket will not honour
                # — the one way blob_expires_at can be wrong in the direction
                # that leaves a consumer holding a dead blob_uri. Greppable at
                # boot is not a guard, but it is the difference between an
                # operator comparing two numbers and an operator guessing one.
                "blob_ttl_seconds": settings.blob_ttl_seconds,
                "blob_timeout_seconds": settings.blob_timeout_seconds,
                "detail_lifecycle": (
                    "reaping is the bucket lifecycle rule on daysSinceCustomTime; "
                    "it must be at least blob_ttl_seconds or the published "
                    "blob_expires_at is longer than the bucket will honour"
                ),
                # Said at boot because the environment still carries the ceiling
                # and an operator would reasonably assume it applies. It bounds a
                # shared disk; a bucket is not one, and re-deriving a bucket's
                # size would mean listing every object every cycle to compute a
                # number the lifecycle rule already acts on. What still holds is
                # the per-blob cap; what replaces the rest is a budget alert,
                # which no process here can enforce.
                "detail": (
                    "retention is the bucket lifecycle rule; "
                    "REPLICATOR_BLOB_MAX_TOTAL_BYTES is not enforced on this backend"
                ),
                "max_blob_bytes": settings.max_blob_bytes,
            },
        )
        return store, None

    # systemd's StateDirectory= creates the parent only, so the leaf is ours to
    # make. Doing it at startup rather than at first write means a
    # misconfigured path fails loudly on boot, not mid-fetch. The failure is
    # logged structurally before re-raising: an uncaught OSError would put the
    # one line that matters into the journal as a bare traceback, unparseable by
    # a pipeline expecting JSON, right before the unit flaps to its restart
    # limit.
    #
    # ensure_directory rather than a bare mkdir so a directory this process
    # creates is left readable by the service that reads the blobs, while one
    # that already exists keeps whatever mode its operator gave it.
    # Resolved first, and passed to everything that touches the tree. The store
    # resolves internally so a later chdir cannot move where blobs land; the
    # sweep has no such protection of its own, and the two reaping and writing
    # different directories is the kind of divergence nothing reports. Resolving
    # before the check rather than after also means the failure below names an
    # absolute path — REPLICATOR_BLOB_DIR defaults to the relative `blobs`, and
    # "blobs is not usable" is not an actionable line.
    blob_dir = settings.blob_dir.resolve()
    try:
        ensure_directory(blob_dir)
    except OSError as exc:
        logger.error(
            "blob directory is not usable",
            extra={"blob_dir": str(blob_dir), "errno": exc.errno},
        )
        raise
    warn_if_unreachable(blob_dir)
    # Touch on, for the same reason as the object store above: the sweep reaps
    # on "since last referenced", and the shared store's default would leave the
    # mtime at the *first* store's. Sweep-safe because that sweep runs beside
    # every write into this tree (#159).
    return SweepSafeLocalBlobStore(blob_dir, touch_on_rereference=True), blob_dir


def _claim_worker_reservation() -> int | str:
    """Copy the unit's ``MemoryLow=`` onto the worker leaf; what ``worker ready`` says (#138).

    ``DelegateSubgroup=worker`` starts the worker in ``<unit>/worker``, and on a host
    without ``memory_recursiveprot`` the unit's reservation stops at ``<unit>``. A
    failed claim costs the worker its protection from reclaim, not the bus, so it is
    logged at ERROR and boot carries on: failing the boot would trade a degraded
    protection for an outage.
    """
    try:
        claimed = claim_worker_memory_low()
    except (OSError, CgroupUnavailableError):
        logger.exception("could not copy the unit's memory.low onto the worker leaf")
        return "claim failed"
    return "not delegated" if claimed is None else claimed


async def run(
    stop: asyncio.Event | None = None,
    *,
    policy_topic: str = streams.CONTENT_FETCH_POLICY,
    replicate_topic: str = streams.CONTENT_REPLICATE,
    persist_topic: str = streams.CONTENT_PERSIST,
    capture_topic: str = streams.CONTENT_CAPTURE,
    media_topic: str = streams.CONTENT_MEDIA,
) -> None:
    """Connect to the bus, ensure the consumer group, and consume until stopped.

    ``stop`` is injectable so tests drive the loop without signals; left unset,
    the process owns its own event and wires SIGTERM/SIGINT to it.

    ``policy_topic`` and the command topics are defaulted arguments for the same
    reason ``content.fetch`` and ``content.blobs`` are: the only caller that moves
    them is a live-broker test working on a scratch stream.
    """
    settings = get_settings()
    configure_logging(settings.log_level)
    worker_memory_low = _claim_worker_reservation()

    # systemd's StateDirectory= creates the parent only, so the leaf is ours to
    # make. Doing it at startup rather than at first write means a
    # misconfigured path fails loudly on boot, not mid-fetch. The failure is
    # logged structurally before re-raising: an uncaught OSError would put the
    # one line that matters into the journal as a bare traceback, unparseable by
    # a pipeline expecting JSON, right before the unit flaps to its restart
    # limit.
    #
    # ensure_directory rather than a bare mkdir so a directory this process
    # creates is left readable by the service that reads the blobs, while one
    # that already exists keeps whatever mode its operator gave it.
    # Resolved first, and passed to everything that touches the tree. The store
    # resolves internally so a later chdir cannot move where blobs land; the
    # sweep has no such protection of its own, and the two reaping and writing
    # different directories is the kind of divergence nothing reports. Resolving
    # before the check rather than after also means the failure below names an
    # absolute path — REPLICATOR_BLOB_DIR defaults to the relative `blobs`, and
    # "blobs is not usable" is not an actionable line.
    # `blob_dir` is None under the object-store backend, and every local-only
    # step goes with it: the directory, the traversal warning, and the sweep.
    store, blob_dir = _prepare_storage(settings)
    permanent_stores = build_permanent_stores(settings)
    captures = build_capture_stores(settings, blob_dir)
    # Media's scratch, emptied of whatever a killed worker left (#362). Before the
    # broker, like the blob tree: a path that will not work fails the boot here.
    media_scratch = (
        prepare_media_scratch(
            settings,
            keep=tuple(
                path
                for path in (blob_dir, settings.media_holds_dir, settings.media_seed_index_file)
                if path is not None
            ),
        )
        if settings.media_enabled
        else None
    )
    # How many media loops (#370): the setting, clamped to the disk after the reap.
    media_names: tuple[str, ...] = ()
    if media_scratch is not None:
        free = scratch_free_bytes(media_scratch)
        loops = media_loops_that_fit(settings, free)
        media_names = media_consumer_names(settings)[:loops]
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
                    "stranded_until_reclaim": list(media_consumer_names(settings)[loops:]),
                },
            )

    owns_signals = stop is None
    # Explicit connection policy (CannObserv/broker#1 R7). The bare from_url
    # this replaces was safe only while the broker was on loopback; see
    # src/core/bus_client.py for why the socket timeout is a floor derived from
    # the live read_block_ms rather than a value chosen for tightness.
    client = build_bus_client(settings)
    # Constructed inside the try, like the signal handlers: anything opened
    # between here and the try would leak the Redis client if it raised.
    fetcher: AsyncFetchDriver | None = None
    # **Ours to close, and the driver will not do it** (CR 1). ``AsyncFetchDriver``
    # closes its client only when it built it — ``_owns_client`` is False the
    # moment one is injected — so ``fetcher.aclose()`` below is a no-op for this
    # client and the pool would leak. Bound here for the same reason ``fetcher``
    # is: the finally must be able to name it however the try failed.
    fetch_client: httpx.AsyncClient | None = None
    # The AIA completer's issuer client is ours too (#298), for the same reason.
    completer: ChainCompleter | None = None
    # Bound before the try for the same reason ``fetcher`` is: the finally block
    # below iterates it, and a failure between here and its assignment would
    # raise NameError over the real error.
    writers: dict[str, AsyncGcsDriver] = {}
    # Media's own (#362), bound here for the same reason: the finally closes them.
    media_client: httpx.AsyncClient | None = None
    media_closers: tuple[Callable[[], Awaitable[None]], ...] = ()
    try:
        # One driver for the worker's lifetime, not one per message: it wraps an
        # httpx.AsyncClient whose connection pool is the point, and a per-message
        # driver would open and discard a pool per fetch. Closed in the same
        # finally as the Redis client — both are ours because we opened them.
        # The *client* is released separately, just below: an injected one is
        # not the driver's to close (CR 1).
        fetch_client = build_fetch_client(settings, verify=verify_context())
        fetcher = AsyncFetchDriver(fetch_client)
        # On the *same* context (#298): an intermediate it learns from a leaf's AIA
        # URL is only useful in the store the fetch transport handshakes with.
        completer = ChainCompleter(
            verify_context(), blocked=blocked_networks(settings.blocked_destination_cidrs)
        )
        # Installed inside the try so the handlers are always removed again —
        # outside it, a failure between install and the try would leak global
        # signal state (harmless for a dying process, not for an in-process test).
        if stop is None:
            stop = asyncio.Event()
            install_signal_handlers(stop)

        consumer = build_consumer(client, settings)
        # The second command stream (#29). Its own group, its own PEL, its own
        # dedupe namespace — everything a competing-consumer command stream needs
        # not to interfere with the first one.
        replicate_consumer = build_consumer(
            client, settings, topic=replicate_topic, group=settings.replicate_consumer_group
        )
        # Recomputed rather than read back off the readers: AsyncBusConsumer keeps
        # its consumer name private, and these are only for the journal. Through
        # the same function ``build_consumer`` used, so the names logged are the
        # names registered by construction rather than by two call sites agreeing
        # (#77, CR round 1).
        fetch_consumer_name = consumer_name_for(settings, settings.consumer_group)
        replicate_consumer_name = consumer_name_for(settings, settings.replicate_consumer_group)
        # The third command stream (#114 step 6), **only when an operator turned it
        # on**. No consumer means no group, so no `XGROUP CREATE … MKSTREAM` on a
        # broker that may not grant `content.persist` yet (broker#64): that refusal
        # does not retry, and would stop the worker, fetch included.
        persist_consumer = (
            build_consumer(
                client, settings, topic=persist_topic, group=settings.persist_consumer_group
            )
            if settings.persist_enabled
            else None
        )
        persist_consumer_name = consumer_name_for(settings, settings.persist_consumer_group)
        # The fourth (#138), on the same terms.
        capture_consumer = (
            build_consumer(
                client, settings, topic=capture_topic, group=settings.capture_consumer_group
            )
            if settings.capture_enabled
            else None
        )
        capture_consumer_name = consumer_name_for(settings, settings.capture_consumer_group)
        # The fifth (#362), on the same terms.
        # One consumer per media loop (#370), each its own slot in the one group.
        media_consumers = [
            build_consumer(
                client,
                settings,
                topic=media_topic,
                group=settings.media_consumer_group,
                consumer=name,
            )
            for name in media_names
        ]
        media_consumer = media_consumers[0] if media_consumers else None
        # The fetch credential table, the same kind of host state (#216): read once,
        # values included, so a bad value file drops its binding here and not at the
        # first credentialed fetch. Never raises; unset provisions nothing.
        fetch_credentials = load_fetch_credentials(settings.fetch_credentials_file)
        # Host state, read once at boot: which destinations an operator
        # provisioned here. Unset means nothing is provisioned and every
        # replicate command is refused — the safe default (contract T5), and
        # every host's state until an operator writes the table (this VM's
        # until #86 provisioned `primary`).
        aliases = load_alias_table(
            settings.replication_aliases_file,
            # No alias may bind a bucket this host keeps blobs in (#114).
            host_stores=tuple(
                b
                for b in (settings.blob_bucket, settings.permanent_bucket, settings.capture_bucket)
                if b
            ),
        )
        # One driver per provisioned binding, built **here** and not per command:
        # ``storage.Client()`` resolves ADC synchronously — key files, and on a
        # GCE-style host the metadata server — so constructing it inside the loop
        # would put a blocking credential lookup on the event loop once per
        # replicate command. Empty on a host with nothing provisioned, which is
        # every host until an operator writes an alias table.
        #
        # **A blocking call, deliberate, and only here** (CR #4). It starves
        # nothing: no task exists yet, so the loop has nothing else to run. What
        # it does cost is shutdown latency — signal handlers are installed by
        # this point, so a SIGTERM arriving inside that window sets `stop` but is
        # not *seen* until the call returns. Startup-only, and cheaper than the
        # alternative: `to_thread` here would buy responsiveness during a window
        # in which there is nothing to respond to. Move it off the loop only if
        # it ever moves out of startup. (The release check beside it, #52, is one
        # `lstat` since #151: the subprocess it replaced was the second call.)
        writers = build_writers(aliases)
        # Default start_id="$" reads only messages added after group creation,
        # and is read only then: ensure_group leaves an existing group alone, so
        # flipping REPLICATOR_CONSUMER_START_ID moves nothing on a broker that has
        # both groups — see the setting for the XGROUP SETID caveat. On a fresh
        # broker, Watcher's commands published before the first boot are skipped;
        # they close no fact, which is the silence the issuer's reaper re-issues
        # through (issuer contract MUST-6), so "$" stands with a live issuer too.
        #
        # Each through `retry_at_boot` (#133): a start that boots into a broker
        # still down waits it out with the loop's backoff and ceiling instead of
        # exiting on the first call, so `worst_case_outage_seconds` bounds every
        # start, not only the one already in the loop. A `NoPermissionError` here
        # still exits at once (broker#64). A `stop` during the backoff ends the
        # run here, before the replay: past this point every step either reads
        # nothing or logs a summary of work it never did (#133 CR 1).
        #
        # Capture's group is created at `0`, never `$` (#138): Replicator holds no
        # XLEN on a command stream, so it cannot prove one empty, and `0` makes
        # "never at `$` against entries" true by construction. Inert once the
        # group exists, like the setting.
        for boot_consumer, boot_group, start_id in (
            (consumer, settings.consumer_group, settings.consumer_start_id),
            (replicate_consumer, settings.replicate_consumer_group, settings.consumer_start_id),
            (persist_consumer, settings.persist_consumer_group, settings.consumer_start_id),
            (capture_consumer, settings.capture_consumer_group, "0"),
            # Media's at `0` too (#362), and for capture's reason.
            (media_consumer, settings.media_consumer_group, "0"),
        ):
            if boot_consumer is None:
                continue
            if not await retry_at_boot(
                functools.partial(boot_consumer.ensure_group, start_id=start_id),
                what=f"ensure_group {boot_group}",
                settings=settings,
                stop=stop,
            ):
                logger.info(
                    "worker stopped",
                    extra={"before": "ready", "while": f"ensure_group {boot_group}"},
                )
                return
        # One instance, deliberately shared: the sweep measures the tree and the
        # byte path adds to it between sweeps. Wired to two objects both halves
        # would be individually correct and the ceiling would never fire, with
        # nothing observing the difference until the disk was full.
        usage = BlobUsage()
        # One store for both command loops, for the reason `usage` is one object:
        # wired twice, each half would be individually correct and any state a
        # backend holds — the object store's client pool (#7) — would silently be
        # two (CR #18). Built above, before the broker client, because a storage
        # misconfiguration should fail the boot before anything is opened. The
        # one deliberate second store is capture's (#189): a different bucket,
        # because Archiver may read captures and never a raw blob.
        # Rebuilt from the stream *before* the consume loop starts, not as the
        # first pass of the tail task (#19). Started as a peer, the loop would
        # fetch its opening commands against an empty map and pace every host at
        # the fallback — safe only because the fallback is supposed to be the
        # stricter number, which is the one assumption not worth spending on
        # startup ordering. `ensure_group` above already makes a blocking broker
        # call at boot, so this adds a round trip, not a new failure mode.
        policies = FetchPolicyMap(settings.min_host_interval_seconds)
        # One pacer for every origin request, fetch's and capture's (#138): a
        # host's tolerance is one number however it is asked, and two instances
        # would each be individually polite while together asking twice as often.
        pacer = HostPacer(settings.min_host_interval_seconds, policy=policies.interval_for)
        # After the group, so a browser that cannot start skips nothing. One renderer for
        # capture and a browser fetch (#63): its lock is one browser at a time.
        renderer = (
            await prepare_renderer(settings)
            if capture_consumer is not None or settings.browser_fetch_enabled
            else None
        )
        capture_state = _browser_state(capture_consumer is not None, renderer)
        browser_fetch_state = _browser_state(settings.browser_fetch_enabled, renderer)
        browser_fetcher = (
            BrowserFetcher(
                renderer,
                default_wait_seconds=settings.capture_max_wait_seconds,
                max_bytes=settings.max_blob_bytes,
            )
            if settings.browser_fetch_enabled and renderer is not None
            else None
        )
        # The media path (#362), when on: its own client (no redirects, no body
        # ceiling), fetch's pacer, holds that outlive a restart, and the Gate B cache.
        media_handler = None
        media_seed_entries = 0
        if media_consumer is not None and media_scratch is not None:
            media_client = build_media_client(settings, verify=verify_context())
            media_fetcher = MediaFetcher(
                client=media_client,
                # Fetch's, so an origin's tolerance is one number (#138's rule).
                pacer=pacer,
                holds=HoldBook(settings.media_holds_dir),
                guard=DestinationGuard(
                    blocked=blocked_networks(settings.blocked_destination_cidrs)
                ),
                max_bytes=settings.media_max_bytes,
                disk_reserve_bytes=settings.media_disk_reserve_bytes,
                stop=stop,
            )
            # The settings refuse media without a permanent bucket, so it is there.
            permanent = permanent_stores[0]
            parts = await build_media_analysis_parts(settings, permanent)
            media_closers = parts.closers
            seed = load_media_seed(settings) if parts.copier is not None else SeedIndex({})
            media_seed_entries = len(seed)
            media_handler = build_media_handler(
                fetcher=media_fetcher,
                aliases=aliases,
                writers=build_media_writers(aliases, settings, stop),
                analysis=Analysis(
                    store=permanent,
                    seed=seed,
                    copier=parts.copier,
                    source_md5=parts.source_md5,
                    store_key=permanent.key_for,
                    timeout_seconds=int(settings.replicate_write_timeout_seconds),
                ),
                scratch_dir=media_scratch,
                deadline_seconds=settings.media_max_seconds,
                complete=build_media_publisher(client=client),
                stop=stop,
                # The versions every fact names (CR 2): the rendition id names the
                # recipe, and two builds may encode different bytes for it.
                tools=Tools(versions=tool_versions),
            )
        policy_reader = build_policy_reader(client, topic=policy_topic)
        await replay_policies(policy_reader, policies, stop=stop)
        # **After** the replay, not before (#85). "Ready" naming both groups
        # and both consumer names while the loops had not yet reached a first
        # read is what made a 950-second boot look like event-loop starvation
        # from the broker side. The replay logs its own start, so the window
        # is still bracketed at both ends.
        #
        # And **not at all** once a shutdown has been requested (CR 4). Moving
        # the line after the replay put the interruptible window before the
        # claim rather than after it: `replay_policies` honours the stop event
        # and returns early, so a SIGTERM arriving during an untrimmed
        # stream's replay used to leave `replaying… -> worker ready -> worker
        # stopped` in the journal. Nothing below reads a message either — the
        # tasks see the same event and return — so this asserts nothing that
        # the run then does.
        if not stop.is_set():
            logger.info(
                "worker ready",
                extra={
                    "group": settings.consumer_group,
                    # One name per group since #77 — there is no single process-wide
                    # consumer name any more, and these are what an operator matches
                    # against XINFO output.
                    "consumer": fetch_consumer_name,
                    "replicate_group": settings.replicate_consumer_group,
                    "replicate_consumer": replicate_consumer_name,
                    "build": settings.build_id,
                    # How long this worker will absorb a broker outage before
                    # exiting. In the journal at every boot because the unit's
                    # StartLimitIntervalSec is sized against it, and a config change
                    # that widens it would otherwise be invisible.
                    "worst_case_outage_seconds": settings.worst_case_outage_seconds,
                    # The other number a unit directive is sized against, and the
                    # one #104 made real: TimeoutStopSec sums this, so a
                    # deployment that widens it without widening the unit gets
                    # fetches SIGKILLed on every deploy that lands during one.
                    # Nothing else says it at boot (CR 7).
                    "max_fetch_seconds": settings.max_fetch_seconds,
                    # The worker leaf's memory.low (#138): the unit's MemoryLow=,
                    # re-claimed under delegation. Not the unit's value on a host
                    # whose unit predates #138, or on a dev run.
                    "worker_memory_low": worker_memory_low,
                    # What this host will accept a replicate command for. Empty is
                    # the expected value today and says so plainly, rather than
                    # leaving an operator to infer it from a stream of refusals.
                    "replication_aliases": list(aliases.provisioned),
                    # Whether this worker keeps blobs (#114 step 6), and as whom.
                    "persist": "enabled" if persist_consumer is not None else "disabled",
                    **(
                        {
                            "persist_group": settings.persist_consumer_group,
                            "persist_consumer": persist_consumer_name,
                        }
                        if persist_consumer is not None
                        else {}
                    ),
                    # Whether this worker renders captures (#138). "unavailable":
                    # the group exists and nothing consumes it (CRITICAL above).
                    "capture": capture_state,
                    # Whether a render="browser" fetch has a browser here (#63).
                    # Anything but "enabled" parks such a command, never HTTP.
                    "browser_fetch": browser_fetch_state,
                    **(
                        {
                            "capture_group": settings.capture_consumer_group,
                            "capture_consumer": capture_consumer_name,
                        }
                        if capture_consumer is not None
                        else {}
                    ),
                    # Whether this worker fetches media (#362); the deadline and the
                    # idle Archiver and the broker size against (archiver#662,
                    # broker#185); the ceiling and the reserve the disk is checked by (#372).
                    "media": "enabled" if media_handler is not None else "disabled",
                    **(
                        {
                            "media_group": settings.media_consumer_group,
                            "media_consumer": media_names[0],
                            "media_consumers": list(media_names),
                            "media_concurrency": settings.media_concurrency,
                            "media_max_seconds": settings.media_max_seconds,
                            "media_max_bytes": settings.media_max_bytes,
                            "media_disk_reserve_bytes": settings.media_disk_reserve_bytes,
                            "media_claim_min_idle_ms": settings.media_claim_min_idle_ms,
                            "media_seed_entries": media_seed_entries,
                        }
                        if media_handler is not None
                        else {}
                    ),
                },
            )
        await _run_until_first_exit(
            run_loop(
                client=client,
                consumer=consumer,
                # The same value build_consumer used — threaded explicitly so the
                # PEL the ceiling reads is provably the one the consumer acks against.
                group=settings.consumer_group,
                settings=settings,
                handler=build_handler(
                    fetcher=fetcher,
                    store=store,
                    # None where nothing measures the store (#7). The ceiling
                    # bounds a shared disk, and `BlobUsage` only ever falls when
                    # a sweep re-measures it — so passing the number to a
                    # backend with no sweep would let the byte path's own
                    # estimate climb to it and park every command there,
                    # permanently, waiting on a sweep that does not exist.
                    ceiling_bytes=(None if blob_dir is None else settings.blob_max_total_bytes),
                    client=client,
                    settings=settings,
                    usage=usage,
                    # Shared with capture (#138). Its numbers come from the
                    # *same* map the reader below writes to (#19), as a bound
                    # method so the byte path never learns there is a stream
                    # behind it: two maps would both be individually correct and
                    # the policies would never reach the pacer.
                    pacer=pacer,
                    # The same stop event the loop and the sweeper ride, so a
                    # handler waiting out a politeness window does not hold a
                    # SIGTERM for it (#12).
                    stop=stop,
                    # render="browser" (#63). None: parked, never fetched over HTTP.
                    browser_fetcher=browser_fetcher,
                    credentials=fetch_credentials,
                    completer=completer,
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
                stop=stop,
            ),
            # The second command loop: same machinery, different spec (#29). It
            # writes nothing yet — no provider is enabled on any host — so every
            # command is refused with an accurate reason and a real fact, which
            # is what lets Archiver build against it before the writers land.
            run_loop(
                client=client,
                consumer=replicate_consumer,
                group=settings.replicate_consumer_group,
                settings=settings,
                handler=build_replicate_handler(
                    store=store,
                    permanent_stores=permanent_stores,
                    # Captures are not published (archiver#411): refused by name,
                    # not by being absent from the sources (#189).
                    refused_stores=captures.refused,
                    aliases=aliases,
                    writers=writers,
                    # The success fact is the handler's to publish, exactly as
                    # blob_available is the byte path's — the loop sees failures.
                    complete=build_completion_publisher(client=client),
                    write_timeout_seconds=settings.replicate_write_timeout_seconds,
                ),
                reporter=build_replicate_reporter(client=client),
                spec=REPLICATE_SPEC,
                stop=stop,
            ),
            # The third command loop (#114 step 6), when enabled. The settings
            # refuse persist without a permanent bucket, so the store is there.
            *(
                []
                if persist_consumer is None
                else [
                    run_loop(
                        client=client,
                        consumer=persist_consumer,
                        group=settings.persist_consumer_group,
                        settings=settings,
                        handler=build_persist_handler(
                            store=store,
                            permanent=permanent_stores[0],
                            # A capture is kept with captures, never in the raw
                            # permanent store (#189).
                            captures=captures.family,
                            complete=build_persisted_publisher(client=client),
                        ),
                        reporter=build_persist_reporter(client=client),
                        spec=PERSIST_SPEC,
                        stop=stop,
                    )
                ]
            ),
            # The fourth command loop (#138), when enabled and the browser
            # started. Fetch's pacer, usage and ceiling: a capture is an origin
            # request on the same disk. **Not fetch's store** (#189): every capture
            # byte lands in the captures bucket, or the local captures root.
            *(
                []
                if capture_consumer is None or renderer is None
                else [
                    run_loop(
                        client=client,
                        consumer=capture_consumer,
                        group=settings.capture_consumer_group,
                        settings=settings,
                        handler=build_capture_handler(
                            renderer=renderer,
                            # Never the raw store (#189): the captures temp tier.
                            store=captures.writer(),
                            settings=settings,
                            pacer=pacer,
                            usage=usage,
                            ceiling_bytes=(
                                None if blob_dir is None else settings.blob_max_total_bytes
                            ),
                            complete=build_captured_publisher(client=client),
                            stop=stop,
                        ),
                        reporter=build_capture_reporter(client=client),
                        spec=CAPTURE_SPEC,
                        stop=stop,
                    )
                ]
            ),
            # The fifth command loop (#362), when enabled, once per slot (#370). Its own
            # reclaim idle, longer than its deadline: the ACL grants no XCLAIM, so nothing
            # heartbeats a running command, and fetch's minute would hand it to a peer
            # mid-fetch — a sibling loop here included.
            *(
                []
                if media_handler is None
                else [
                    run_loop(
                        client=client,
                        consumer=media_loop_consumer,
                        group=settings.media_consumer_group,
                        settings=settings.model_copy(
                            update={"claim_min_idle_ms": settings.media_claim_min_idle_ms}
                        ),
                        handler=media_handler,
                        reporter=build_media_reporter(client=client),
                        spec=MEDIA_SPEC,
                        stop=stop,
                        # Its own abandoned command first, with its kept scratch (#371).
                        own_pending=OwnPending(
                            client=client,
                            topic=media_topic,
                            group=settings.media_consumer_group,
                            consumer=name,
                        ),
                    )
                    for name, media_loop_consumer in zip(media_names, media_consumers, strict=True)
                ]
            ),
            # Retention is a task only over a filesystem. Under the
            # object-store backend the window is a bucket lifecycle rule and
            # `blob_dir` is None, so the sweep is not started rather than started
            # and made to do nothing — a parked no-op task would still be a
            # second thing that can end the worker.
            *(
                []
                if blob_dir is None
                else [
                    run_sweeper(
                        # The captures root too (#189): one disk, one ceiling.
                        roots=(blob_dir, blob_dir / LOCAL_CAPTURES_DIR),
                        settings=settings,
                        usage=usage,
                        stop=stop,
                    )
                ]
            ),
            # Passed last: `_exit_failure` picks the raised failure by argument
            # order, and this task absorbs its own errors anyway, so it should
            # never be the one explaining an exit.
            run_policy_reader(policy_reader, policies=policies, settings=settings, stop=stop),
            stop=stop,
        )
        logger.info(
            "worker stopped",
            extra={"consumer": fetch_consumer_name, "replicate_consumer": replicate_consumer_name},
        )
    finally:
        if owns_signals:
            remove_signal_handlers()
        if fetcher is not None:
            await fetcher.aclose()
        if fetch_client is not None:
            # After the driver, not instead of it: aclose() is idempotent and a
            # future co-core that does own an injected client must not find this
            # one already closed out from under it.
            await fetch_client.aclose()
        if completer is not None:
            await completer.aclose()
        if media_client is not None:
            await media_client.aclose()
        for close in media_closers:
            try:
                await close()
            except Exception as exc:
                logger.warning(
                    "failed to close a media seam",
                    extra={"error": f"{type(exc).__name__}: {exc}"},
                )
        for alias, writer in writers.items():
            # Ours because we built them: the driver closes the transport it
            # owns, and a client left open holds an HTTP session past shutdown.
            #
            # Guarded per writer (CR #30) because this loop runs *before*
            # ``client.aclose()``: unguarded, one raising driver skipped every
            # writer after it and leaked the Redis client too — a shutdown path
            # where the first failure costs every release that follows it.
            try:
                await writer.aclose()
            except Exception as exc:
                logger.warning(
                    "failed to close a provider writer",
                    extra={"alias": alias, "error": f"{type(exc).__name__}: {exc}"},
                )
        await client.aclose()


def main() -> None:
    """Console entry point."""
    asyncio.run(run())


if __name__ == "__main__":
    main()
