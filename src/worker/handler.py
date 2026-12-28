"""The byte path: fetch -> fingerprint -> temp-store -> ``blob_available``.

Fills the seam ``src.worker.loop`` dispatches to. The loop owns a message's fate;
this module's only vocabulary for influencing it is raising —
``PermanentFetchError`` to dead-letter now, ``TransientFetchError`` to leave the
message pending for the next reclaim, and since #17
``CompletedWithoutBlobError`` to close the command with a fact and no DLQ entry: a 304,
or a held host (#390).
"""

import asyncio
import math
import ssl
from collections.abc import Awaitable
from datetime import UTC, datetime, timedelta
from email.utils import parsedate_to_datetime
from typing import NamedTuple, Protocol
from urllib.parse import urlsplit

import httpx
from co_core.effects.bus import BusPublish
from co_core.effects.fetch import FetchContent, FetchResult
from co_core.pure.adapters.bus import streams
from co_core.pure.adapters.bus.envelope import to_wire
from co_core.pure.models.changes import BlobAvailableEvent, ContentFetchCommand
from co_core.pure.util.aliases import validate_fetch_credential
from co_core.pure.util.blobstore import BlobStore
from co_core.pure.util.hashing import sha256
from co_core_aio.bus import AsyncBusPublisher
from redis.asyncio import Redis

from src.core.config import Settings
from src.core.errors import (
    CompletedWithoutBlobError,
    FailureReason,
    PermanentFetchError,
    TransientFetchError,
    is_terminal_provider_status,
)
from src.core.logging import get_logger
from src.storage.sweeper import BlobUsage
from src.worker.browser import RenderDeadlineError, Wait, wait_condition
from src.worker.browser_fetch import WAIT_BOUND, stage_bound
from src.worker.credentials import (
    UNCREDENTIALED_HEADERS,
    FetchCredentialTable,
    Resolved,
    unprovisioned,
)
from src.worker.egress import command_scope, scope_refusal
from src.worker.headers import (
    HEADER_NAME,
    HEADER_VALUE,
    MAX_REQUEST_HEADER_BYTES,
    MAX_REQUEST_HEADERS,
    REFUSED_HEADER_PREFIX,
    REFUSED_HEADERS,
)
from src.worker.holds import HoldBook
from src.worker.loop import Handler, park
from src.worker.pacing import HostPacer, HostPolicy
from src.worker.tls import CHAIN_CODES

logger = get_logger(__name__)

# "the caller said nothing", distinct from an explicit ``None`` — which is a
# meaningful value for ``ceiling_bytes`` and means *do not enforce one* (#7). A
# plain ``None`` default would collapse the two and make the object-store
# backend's posture the accidental default for every direct caller.
_CEILING_FROM_SETTINGS = object()

# What a response with no usable Content-Type is stored and announced as.
DEFAULT_MEDIA_TYPE = "application/octet-stream"

# How long a header value may be before the fact refuses to carry it.
#
# The passthrough fields (etag, last_modified, content_type_raw) are strings the
# *origin* chooses, riding onto a broadcast stream nothing trims. A generous
# bound costs nothing real — an ETag is tens of characters, an HTTP-date is 29 —
# and a value past it is not a validator, it is an origin misbehaving.
#
# Over the bound the value is **dropped, not truncated**. A truncated ETag
# replayed in an If-None-Match is a validator that can never match: the origin
# answers 200 every time while the issuer believes it asked conditionally, which
# is strictly worse than having sent no validator at all.
MAX_HEADER_VALUE_LENGTH = 1024

# Non-2xx statuses worth another attempt. 5xx is the origin failing rather than
# refusing; 429 and 408 are it asking for later explicitly. Everything else
# non-2xx is the origin's settled answer — re-fetching a 404 gets another 404,
# so retrying only postpones the dead-letter while holding a PEL slot.
#
# The retry cadence is REPLICATOR_CLAIM_MIN_IDLE_MS, so this is deliberately not
# a tight loop against a struggling origin: raising leaves the message pending
# and the next reclaim brings it back a minute later.
_RETRYABLE_STATUSES = frozenset({408, 429})

# The one non-2xx that is an *answer* rather than a refusal: the origin agreeing
# that the issuer's copy is current. Classified on the status alone — see
# ``_raise_for_status``.
_NOT_MODIFIED = 304

# The statuses that are the origin asking to be asked less often (#25). A 429 is
# it refusing outright, a 503 is it saying it cannot cope; both are evidence about
# this origin's tolerance, which is exactly what the pacer's escalation is for.
#
# Deliberately narrower than ``TransientFetchError``: a 500 or a 504 is transient
# too, but it is an origin bug or a slow upstream rather than a statement about
# request *rate*, and escalating on it would slow a host for a fault more requests
# would not have caused. Keyed on the status here rather than on the exception for
# that reason — the exception type cannot express the distinction.
_RATE_LIMIT_STATUSES = frozenset({429, 503})

# The request headers that make a 304 something Replicator asked for (#11 sends
# them; #17 is what happens when one works). Read off the command as the issuer
# spelled it, folded here, so the check cannot disagree with what went out.
_VALIDATOR_HEADERS = frozenset({"if-none-match", "if-modified-since"})

# ``ContentFetchCommand.render`` (cannobserv#602, #63). ``None`` reads as ``http``.
# An exact match, so ``"HTTP"`` is refused: this is what ``ContentFetchCommandEmit``'s
# ``RenderMode`` admits, and a consumer more lenient than the producer's own model
# would accept spellings no conforming issuer can send.
RENDER_HTTP = "http"
RENDER_BROWSER = "browser"
_RENDER_MODES = frozenset({RENDER_HTTP, RENDER_BROWSER})

# The one issuer header a browser fetch sends: it becomes the browser's own user
# agent, on the document and every request the page makes (#63, operator call 1A).
# Any other header is refused under ``browser``. Sent on every request the page
# makes, an ``Authorization`` would reach whatever hosts the page's author chose;
# sent on the document alone, it would silently fall off at the first redirect.
_BROWSER_HEADERS = frozenset({"user-agent"})


class RequestOptions(NamedTuple):
    """What the command asked the fetch itself to look like (#11).

    ``None`` on both fields is the omitted-field shape and means the driver's own
    defaults, unchanged — the compatibility promise the additive co-core fields
    were designed around (cannobserv#272).
    """

    headers: dict[str, str] | None
    timeout: float | None
    render: str = RENDER_HTTP
    # Header name, as the issuer spelled it, to a ``fetch-<role>`` reference (#216).
    # References only: values are resolved from the host's table, never carried here.
    credential_headers: dict[str, str] | None = None
    # The condition after ``load``, validated; only ever set under ``browser`` (#285).
    wait: Wait | None = None


class Fetcher(Protocol):
    """The fetch seam — ``co_core_aio.fetch.AsyncFetchDriver`` in production."""

    async def execute(self, effect: FetchContent) -> FetchResult: ...


class BrowserFetch(Protocol):
    """What ``render="browser"`` reaches: a ``Fetcher`` bound to one command's wait (#285).

    ``src.worker.browser_fetch.BrowserFetcher`` in production.
    """

    def waiting(self, wait: Wait | None) -> Fetcher: ...


class ChainCompletion(Protocol):
    """What an incomplete chain is handed to (#298).

    ``src.worker.tls.ChainCompleter`` in production: it learns the missing
    intermediates from the leaf's AIA URLs into the fetch transport's own context,
    and returns how many it added.
    """

    async def complete(self, host: str, port: int) -> int: ...


class Paced(Protocol):
    """What pacing reads off a command: fetch's and capture's alike (#138)."""

    @property
    def command_id(self) -> str: ...

    @property
    def url(self) -> str: ...


def build_handler(
    *,
    fetcher: Fetcher,
    store: BlobStore,
    client: Redis,
    settings: Settings,
    usage: BlobUsage | None = None,
    ceiling_bytes: int | None = _CEILING_FROM_SETTINGS,
    policy: HostPolicy | None = None,
    pacer: HostPacer | None = None,
    holds: HoldBook | None = None,
    park_above_seconds: float | None = None,
    stop: asyncio.Event | None = None,
    blobs_topic: str = streams.CONTENT_BLOBS,
    browser_fetcher: BrowserFetch | None = None,
    credentials: FetchCredentialTable | None = None,
    completer: ChainCompletion | None = None,
) -> Handler:
    """Wire the byte path into a handler the loop can dispatch to.

    ``usage`` is the blob tree's measured size, shared with the retention task —
    the sweep re-measures it, this handler adds to it, and it is the one thing
    standing between a burst and a full disk. Left unset it is
    private to this handler, which only makes the ceiling later to notice; the
    worker passes the shared instance.

    ``ceiling_bytes`` is what that measurement is compared against, and **``None``
    means nothing measures it** — the object-store backend, where there is no
    sweep and no shared disk to protect (#7). Passed explicitly rather than read
    from ``settings`` here, because the two writers of ``usage`` are not
    symmetrical: only the sweep can bring the number *down*, so an unswept
    backend accumulates past any ceiling given enough traffic and then refuses
    every fetch transiently — parking commands in the PEL to wait on a sweep that
    will never run. A worker that has silently stopped fetching while every
    health signal looks fine.

    ``pacer`` is per-host politeness (#12). Built from ``settings`` when not
    injected, deliberately: unwired it fails *open*, and a byte path that
    silently stopped pacing looks exactly like one that is working. Tests inject
    one with a controlled interval and clock.

    ``policy`` is where the per-host numbers come from (#19) — in the worker,
    ``FetchPolicyMap.interval_for``. Passed as a bare callable rather than the
    map itself so this module stays ignorant of ``content.fetch-policy``, the
    same way ``loop.py`` stays ignorant of ``content.blobs``. Ignored when
    ``pacer`` is injected: a caller supplying its own pacer has already decided
    what that pacer consults.

    ``holds`` is the held hosts (#390), whose commands are refused before any request.
    Built from ``settings`` when not injected, for ``pacer``'s reason: unwired, it would
    fail open. A book is only a directory, so a second one reads the same holds.

    ``park_above_seconds`` is where a pacing wait stops being slept through and
    starts parking the message. Defaults to the poll window — a wait no longer
    than one blocking read adds nothing to the shutdown latency the unit's
    ``TimeoutStopSec`` is already sized for, and a longer one would hold the
    serial consume path against every other host's commands.

    ``stop`` lets a sleeping handler notice a SIGTERM. Unset, the sleep simply
    runs its course; the bound above is what keeps that from mattering.

    ``blobs_topic`` is a defaulted argument rather than a setting, for the same
    reason ``build_consumer``'s ``topic`` is: the only caller that moves it is a
    live-broker test, which must keep its facts on a scratch stream. A fact
    written to the real ``content.blobs`` during a test would be a genuine
    announcement of a blob under ``tmp_path`` — gone before any consumer reads it.

    ``browser_fetcher`` is where a ``render="browser"`` command goes (#63), and
    ``None`` means this worker has no browser: the flag is off, or the boot
    preflight failed. Such a command is parked, **never** fetched over HTTP.

    ``credentials`` is the host's fetch credential table (#216), read at boot.

    ``completer`` completes an incomplete chain from its AIA URLs (#298); an HTTP
    fetch whose verify failure an intermediate can fix is chased once and retried
    once. ``None`` leaves every verify failure to #296's ceiling.
    ``None`` means nothing is provisioned: a command carrying ``credential_headers``
    is refused ``credential_unknown``, never fetched without them.
    """
    publisher = AsyncBusPublisher(client)
    credentials = credentials if credentials is not None else unprovisioned()
    usage = usage if usage is not None else BlobUsage()
    ceiling = (
        settings.blob_max_total_bytes if ceiling_bytes is _CEILING_FROM_SETTINGS else ceiling_bytes
    )
    pacer = (
        pacer if pacer is not None else HostPacer(settings.min_host_interval_seconds, policy=policy)
    )
    holds = holds if holds is not None else HoldBook(settings.media_holds_dir)
    if park_above_seconds is None:
        park_above_seconds = settings.read_block_ms / 1000
    stop = stop if stop is not None else asyncio.Event()

    async def handle(command: ContentFetchCommand) -> None:
        # Ahead of the ceiling deliberately. Validation is pure and free; the
        # ceiling raise is *transient* and parks the message in the PEL until a
        # sweep frees space. A command that can never succeed must not wait a
        # sweep interval to reach a conclusion available immediately.
        options = _request_options(
            command, settings.max_fetch_timeout_seconds, settings.capture_max_wait_seconds
        )
        # Pure too, against the frozen table, and ahead of the ceiling for the same
        # reason: a reference nobody provisioned stays unprovisioned until a restart.
        scoped = _resolve_credentials(options, command, credentials)
        selected = _select_fetcher(options, command, fetcher, browser_fetcher)
        raise_for_ceiling(usage, ceiling)
        # Last of the three, and after the ceiling on purpose: spending a wait to
        # reach a check that was going to park the message anyway is a wait the
        # origin never benefits from. The cost of that ordering is that the tree
        # can cross the ceiling *during* a wait — bounded by park_above_seconds,
        # and the ceiling is an inter-sweep estimate either way (CR #9).
        paced_seconds = await pace(
            pacer,
            command,
            holds=holds,
            held_reason=FailureReason.ORIGIN_REFUSED,
            stop=stop,
            park_above_seconds=park_above_seconds,
        )
        result = await _fetch(
            selected,
            command,
            options,
            deadline_seconds=settings.max_fetch_seconds,
            credentials=scoped,
            # Chromium completes chains itself, through the SOCKS guard (#298).
            completer=completer if options.render == RENDER_HTTP else None,
        )
        # Stamped here rather than at publish: occurred_at is when the fact went
        # onto the bus, which under a reclaim is minutes after the bytes were on
        # the wire. This is the closest the handler can stand to that instant.
        fetched_at = datetime.now(UTC)
        # Folded once, here rather than after the guards, because the escalation
        # below needs Retry-After off a response the classifier is about to raise
        # on. Cheap, and unconditional either way.
        headers = _folded_headers(result)
        # Ahead of the classifier and not inside it: this is a side effect on
        # shared state, while ``_raise_for_status`` is a pure status -> outcome
        # function that #17 gave three arms. Reporting from here also reads the
        # status off the *result*, which is the only place it survives —
        # ``TransientFetchError`` carries no status code, so a call site that
        # waited for the raise could not tell a 429 from a 504.
        report_rate_limited(pacer, command, result.status_code, headers, now=fetched_at)
        _raise_for_status(result, command)
        _raise_for_size(result, command, settings.max_blob_bytes)
        fingerprint = sha256(result.content)
        media_type = _media_type(headers)
        # Asked before storing, because store's short-circuit does not report
        # which branch it took and counting a re-store would inflate the tree's
        # measured size on every redelivery.
        #
        # Racy either way — two workers can both see a new fingerprint and both
        # count it, and a sweep reaping between the two calls means a genuinely
        # new write goes uncounted. Both drifts are bounded by the sweep
        # interval, after which observe() replaces the estimate outright.
        is_new = not await in_store(asyncio.to_thread(store.exists, fingerprint))
        # Read *before* the store, so the horizon published below can only be
        # earlier than the blob's real one. store() stamps the mtime the sweep
        # measures against, and mtime >= stored_at by however long the write
        # takes; deriving the horizon from a clock read afterwards would put the
        # announced expiry past the real one, which is the direction that leaves
        # a consumer holding a dead blob_uri.
        stored_at = datetime.now(UTC)
        # Off the loop thread, like every other ``BlobStore`` call from a
        # coroutine (#7). The seam is synchronous by design and both backends
        # block in it — GCS on a network round trip for the whole body, the local
        # one on the ``fsync`` that makes the write survive a crashed machine.
        # Awaiting it here is what keeps one command's storage from being a lien
        # on every other command's poll. ``tests/worker/test_storage_offloop.py``
        # holds the rule by watching which thread the store ran on.
        blob_uri = await in_store(
            asyncio.to_thread(store.store, result.content, fingerprint, media_type)
        )
        if is_new and ceiling is not None:
            # Only counted where something reads it (CR #9). Under the
            # object-store backend nothing measures the store and nothing ever
            # brings this number down, so accumulating would leave a counter
            # that only rises and means nothing — which the next reader would
            # reasonably mistake for a measurement.
            usage.add(len(result.content))
        await _publish(
            publisher,
            blobs_topic,
            BlobAvailableEvent(
                occurred_at=datetime.now(UTC),
                content_fingerprint=fingerprint,
                blob_uri=blob_uri,
                size_bytes=len(result.content),
                media_type=media_type,
                url=command.url,
                command_id=command.command_id,
                # Copied across, never read (#28). The value is opaque to the
                # byte path — nothing here parses it, branches on it, keys on it,
                # or stores it — so the only way to get it wrong is to transform
                # it. tests/test_boundaries.py holds that line mechanically.
                info_source_id=command.info_source_id,
                # When these bytes stop being retrievable at blob_uri
                # (cannobserv#301). Published because the TTL clock runs from the
                # last fetch *reference* — store() touches the mtime on its
                # content-addressed short-circuit — and no consumer can observe
                # that event. The alternative was every consumer re-deriving the
                # horizon from the contract's MUST-7 TTL, hard-coding a retention
                # policy this service owns and starting the clock in the wrong
                # place. The real reap is later still: the sweep only runs every
                # blob_sweep_interval_seconds, so this errs early in both terms.
                blob_expires_at=stored_at + timedelta(seconds=settings.blob_ttl_seconds),
                # The metadata a broadcast consumer cannot recover once fetching
                # lives here rather than in Watcher (cannobserv#271). Every one
                # is optional, and None means "nobody said" — never a stand-in
                # value that would read as an answer.
                #
                # final_url is passed through exactly as the driver reported it,
                # command.url included in the silence: echoing the request would
                # leave an issuer unable to tell "it landed where I asked" from
                # "nobody knows where it landed" (cannobserv#279).
                #
                # `or None` normalizes the one shape the contract says cannot
                # occur — an empty string is neither a URL nor the None an issuer
                # branches on. Unreachable through the http driver, whose value
                # is str(response.url); this keeps a future driver from inventing
                # a third state the issuer has no rule for.
                final_url=result.final_url or None,
                status_code=result.status_code,
                fetched_at=fetched_at,
                # Raw, unfiltered, on purpose — the asymmetry with the two
                # below is the point. ``content_type_raw`` is never replayed as
                # a request header, so no refusal can be built out of it, and
                # Watcher stores it as an observed fact (watcher#168): filtering
                # it would suppress a real observation for no gain (#60).
                content_type_raw=_passthrough(headers, "content-type"),
                etag=_replayable(headers, "etag"),
                last_modified=_replayable(headers, "last-modified"),
            ),
            command=command,
        )
        logger.info(
            "stored a blob and published blob_available",
            extra={
                "command_id": command.command_id,
                "content_fingerprint": fingerprint,
                "size_bytes": len(result.content),
                "media_type": media_type,
                # Still the one number nothing else keeps. The fact gained the
                # rest of the fetch metadata in #10 — status, landing URL, and
                # the wire instant — but not how long the origin took to give
                # the bytes up, which stays journal-only.
                "duration_ms": result.duration_ms,
                # Names only, never values. The trust-model paragraph these
                # guards answer to is specifically about an issuer attaching an
                # Authorization header; logging its value would re-open the same
                # exposure one layer down, in a journal a wider set of people
                # read than can write to the bus.
                "request_headers": sorted(options.headers or {}),
                # Name -> reference: a key, never a value (#216).
                "credential_headers": dict(options.credential_headers or {}),
                "request_timeout_seconds": options.timeout,
                "render": options.render,
                # The condition's kind, as capture logs it (#285); None = at ``load``.
                "wait": None if options.wait is None else options.wait.kind,
                # Politeness, on the line that already exists rather than one of
                # its own (CR #3): without it a mechanism that caps per-host
                # throughput is absent from the journal, and an operator seeing a
                # slow drain cannot tell "waiting politely" from "origin is
                # slow". A per-fetch datum, correlated with duration_ms above —
                # the *gauge* (how much of the corpus is under pacing) rides
                # pace's own line instead, so a slowly-changing number is not
                # repeated once per command (CR #13).
                "paced_seconds": paced_seconds,
            },
        )

    return handle


async def _publish(
    publisher: AsyncBusPublisher,
    topic: str,
    event: BlobAvailableEvent,
    *,
    command: ContentFetchCommand,
) -> None:
    """Announce the blob, naming it in the journal if the announcement fails.

    Store-then-publish is deliberate — a crash between the two must never
    announce bytes that are not there — but the reverse gap is what leaks. A
    publish that fails in a way the loop cannot classify as transient walks the
    delivery ceiling into ``content.fetch.dlq``, leaving bytes on disk with no
    fact and no ``command_id`` pointing at them: invisible to the bus, and to any
    operator query that starts from ``content.blobs``.

    This is the one moment the orphan is exactly knowable, so it is recorded
    here rather than reconstructed later by reconciling the tree against the fact
    stream — which would make a *delete* decision depend on another service's
    stream-trimming policy.

    The error is re-raised untouched. The loop, not the handler, decides a
    message's fate, and a ``ResponseError`` reaching the DLQ is the right outcome
    for a publish that is not going to start working — with the carve-out that
    ``OutOfMemoryError`` is a ``ResponseError`` subclass the loop now classifies
    transient (#20), so a broker out of memory retries instead (see
    ``loop._TRANSIENT_ERRORS``).
    """
    try:
        await publisher.execute(BusPublish(topic, to_wire(event)))
    except Exception as exc:
        logger.error(
            "stored a blob but failed to publish blob_available — it is now an orphan",
            extra={
                "command_id": command.command_id,
                "content_fingerprint": event.content_fingerprint,
                "blob_uri": event.blob_uri,
                "size_bytes": event.size_bytes,
                "error": f"{type(exc).__name__}: {exc}",
                # Orphans are reaped as ordinary aged blobs; what matters is that
                # a rising count of these reads as a publishing failure rather
                # than as normal expiry.
                "detail": "no fact references these bytes; they expire on the blob TTL",
            },
        )
        raise


def _request_options(
    command: ContentFetchCommand, max_timeout: float, default_wait: float
) -> RequestOptions:
    """Validate the command's per-fetch options and shape them for the driver.

    Every refusal here is a :class:`PermanentFetchError`: an issuer that sent an
    unsendable header will send it again on the next reclaim, and the guards
    exist precisely so the issuer *hears* about it — through a terminal
    ``fetch_failed`` naming ``invalid_request_options`` — rather than receiving
    bytes fetched under conditions it did not ask for.
    """
    headers = _request_headers(command.headers)
    credential_headers = _request_credential_names(command.credential_headers, headers)
    timeout = _request_timeout(command.timeout_seconds, max_timeout)
    render = _request_render(command.render, headers, credential_headers)
    return RequestOptions(
        headers=headers,
        timeout=timeout,
        render=render,
        credential_headers=credential_headers,
        wait=_request_wait(command, render, stage_bound(timeout, default_wait)),
    )


def _request_wait(command: ContentFetchCommand, render: str, bound: float) -> Wait | None:
    """The command's ``wait``, or the refusal that closes it (#285, cannobserv#820).

    After every ``render`` rule, as co-core orders it. Beside ``"http"`` or ``None`` it
    is **refused, not ignored**: a plain request has no page to wait on, and ignoring
    it would hand the issuer bytes it asked to be conditioned on something. Under
    ``browser``, capture's checks, against this command's own per-stage bound: the
    one the load then waits each stage under.
    """
    if command.wait is None:
        return None
    if render != RENDER_BROWSER:
        raise _invalid_options(
            f"wait beside render={command.render!r}: a plain request has no page to wait on"
        )
    return wait_condition(command.wait, bound, invalid=_invalid_options, ceiling=WAIT_BOUND)


def _request_credential_names(
    credential_headers: dict[str, str] | None, headers: dict[str, str] | None
) -> dict[str, str] | None:
    """Guard ``credential_headers``' names with ``headers``' rules, folded with them (#216).

    C4: the request-option guards cover the union of both maps. So a name in both
    (co-core E3) or twice by case (E4) is a duplicate, and the count bound is over
    both. E5's names (``UNCREDENTIALED_HEADERS``) are refused too. The byte bound
    needs the resolved values, so it waits for :func:`_resolve_credentials`.

    ``None`` and ``{}`` both mean no credential, and both return ``None``: today's
    path. References aren't checked here; resolution closes an unknown one with its
    own token.
    """
    if not credential_headers:
        return None
    issued = headers or {}
    if len(issued) + len(credential_headers) > MAX_REQUEST_HEADERS:
        raise _invalid_options(
            f"{len(issued)} headers and {len(credential_headers)} credential headers, "
            f"over the {MAX_REQUEST_HEADERS} allowed"
        )
    seen: set[str] = set()
    for name in credential_headers:
        key = name.lower()
        if not HEADER_NAME.match(key):
            raise _invalid_options(f"credential_headers: {name!r} is not a valid header name")
        if key in REFUSED_HEADERS or key.startswith(REFUSED_HEADER_PREFIX):
            raise _invalid_options(
                f"credential_headers: {name!r} is not a header Replicator will send"
            )
        if key in UNCREDENTIALED_HEADERS:
            raise _invalid_options(f"credential_headers: {name!r} is never a credential header")
        if key in issued:
            raise _invalid_options(f"{name!r} is in both headers and credential_headers")
        if key in seen:
            raise _invalid_options(
                f"credential_headers: {name!r} was given more than once, differing only in case"
            )
        seen.add(key)
    return dict(credential_headers)


def _resolve_credentials(
    options: RequestOptions, command: ContentFetchCommand, table: FetchCredentialTable
) -> tuple[Resolved, ...]:
    """Each reference against the host's table, then the byte bound and the first hop.

    D4 step 2, in order:

    - a reference off ``fetch-<role>``, never provisioned, or dropped at load is
      ``credential_unknown``. An off-rule one isn't quoted: ``detail`` is published,
      and the likeliest wrong value where a reference belongs is a pasted secret;
    - a header other than the binding's is ``credential_refused`` (operator call 3);
    - the byte bound over both maps, **the resolved values counted** (C4), is
      ``invalid_request_options``. ``len()`` of a ``SecretStr`` reads no value;
    - the submitted URL outside any binding's scope is ``credential_refused``. The
      transport checks every hop again; this check closes the command before the
      ceiling and the pacer spend anything on a request that would never go out.
    """
    if not options.credential_headers:
        return ()
    resolved: list[Resolved] = []
    for name, reference in options.credential_headers.items():
        # co-core's validator, which ``fullmatch``es, so a trailing newline fails
        # whatever the exported pattern's anchor (cannobserv#763, #232).
        try:
            validate_fetch_credential(reference)
        except ValueError:
            raise PermanentFetchError(
                f"credential_headers[{name!r}] is not a fetch-<role> reference "
                "(not quoted: a wrong value here is most often a pasted secret)",
                reason=FailureReason.CREDENTIAL_UNKNOWN,
            ) from None
        credential = table.resolve(reference)
        if credential is None:
            raise PermanentFetchError(
                f"credential_headers[{name!r}] names {reference}, "
                "which this host has not provisioned",
                reason=FailureReason.CREDENTIAL_UNKNOWN,
            )
        if name.lower() != credential.header:
            raise PermanentFetchError(
                f"credential_headers[{name!r}] names {reference}, "
                f"which is bound to the {credential.header!r} header only",
                reason=FailureReason.CREDENTIAL_REFUSED,
            )
        resolved.append(Resolved(reference, credential))
    total = sum(len(key) + len(value) + 4 for key, value in (options.headers or {}).items())
    total += sum(len(r.credential.header) + len(r.credential.value) + 4 for r in resolved)
    if total > MAX_REQUEST_HEADER_BYTES:
        raise _invalid_options(
            f"headers and credential headers exceed the {MAX_REQUEST_HEADER_BYTES}-byte "
            "bound, the resolved values counted"
        )
    try:
        url = httpx.URL(command.url)
    except httpx.InvalidURL as exc:
        raise PermanentFetchError(
            f"{command.url} is not fetchable: {exc}", reason=FailureReason.NOT_FETCHABLE
        ) from exc
    if (why := scope_refusal(url, resolved)) is not None:
        raise PermanentFetchError(why, reason=FailureReason.CREDENTIAL_REFUSED)
    return tuple(resolved)


def _request_render(
    render: str | None,
    headers: dict[str, str] | None,
    credential_headers: dict[str, str] | None = None,
) -> str:
    """The command's render mode, or the refusal that closes it (#63).

    Two refusals, both co-core's (``FetchFailedEvent``'s docstring lists them), and
    a third that is this repo's (operator call 1A):

    - **an unknown mode.** ``render`` is a plain ``str`` on the class the consume
      path decodes, so ``"pdf"`` arrives intact and must be closed here;
    - **a validator beside ``browser``** (cannobserv#602 decision 3). A rendered
      page has no upstream ``etag`` / ``last_modified`` to replay;
    - **any other header but ``user-agent`` beside ``browser``.**

    ``headers`` is the *folded* map ``_request_headers`` returned, so the
    case-insensitive match is the existing fold, not a second one. The validator
    check comes first only so its message names the rule an issuer most likely
    broke.
    """
    if render is None or render == RENDER_HTTP:
        return RENDER_HTTP
    if render != RENDER_BROWSER:
        raise _invalid_options(f"render={render!r} is not one of {sorted(_RENDER_MODES)}")
    if credential_headers:
        # co-core's E1 (D5): a browser sends a header to every host the page
        # contacts, and no per-hop scope exists inside a browser.
        raise _invalid_options(
            "credential_headers beside render='browser': a browser would send them "
            "to every host the page contacts"
        )
    names = set(headers or {})
    if validators := sorted(names & _VALIDATOR_HEADERS):
        raise _invalid_options(
            f"a validator ({', '.join(validators)}) beside render='browser': "
            "a rendered page has none to match"
        )
    if others := sorted(names - _BROWSER_HEADERS):
        raise _invalid_options(
            f"only user-agent is sent under render='browser', not {', '.join(others)}"
        )
    return RENDER_BROWSER


def _select_fetcher(
    options: RequestOptions,
    command: ContentFetchCommand,
    fetcher: Fetcher,
    browser_fetcher: BrowserFetch | None,
) -> Fetcher:
    """The HTTP driver, or the browser; a ``browser`` command never falls back (#63).

    No browser here is **transient** (operator call 3): parked in the PEL, the way
    capture's backlog waits for a browser that would not start, so a restart that
    fixes it resumes the work and the issuer's reaper is the backstop. Raised
    before the ceiling and the pacer, because no origin request is going to
    happen and none should be recorded against the host.
    """
    if options.render != RENDER_BROWSER:
        return fetcher
    if browser_fetcher is None:
        logger.warning(
            "a browser fetch arrived and this worker has no browser; leaving it parked",
            extra={
                "command_id": command.command_id,
                "detail": "REPLICATOR_BROWSER_FETCH_ENABLED is off, or the browser "
                "failed its boot preflight (see the worker ready line)",
            },
        )
        raise TransientFetchError(
            f"{command.url}: render='browser' and there is no browser on this worker"
        )
    return browser_fetcher.waiting(options.wait)


def _request_headers(headers: dict[str, str] | None) -> dict[str, str] | None:
    """Fold an issuer's headers to lowercase, refusing anything unsendable.

    **The fold is what makes "issuer wins" true.** ``AsyncFetchDriver`` merges
    ``{"user-agent": DEFAULT_USER_AGENT, **effect.headers}`` — a plain,
    case-sensitive dict — so a capitalized ``User-Agent`` leaves *both* keys in
    the mapping, and httpx does not resolve them: it puts **two** ``User-Agent``
    field lines on the wire, the default first. Which one applies is then the
    origin's decision (RFC 9110 lets it join repeated lines with a comma), so the
    issuer's value is not overridden so much as adulterated. Verified against a
    real driver and a real socket, not inferred. That is exactly the
    fingerprint-continuity case Watcher needs at cutover (watcher#241), so it
    cannot be left to chance.

    A collision the fold would create is refused rather than resolved
    last-wins — discarding one of two headers an issuer deliberately set is the
    invisible change these guards exist to prevent, and "refuse only when the
    values differ" would make the rule depend on the values instead of the shape.

    Surrounding whitespace is dropped from a **value**, not refused: RFC 9110
    excludes OWS from a field value, the same reading ``_passthrough`` applies to
    the response side. A **name** gets no such treatment — RFC 9110 forbids space
    between a field name and its colon, so padding there is malformed rather than
    optional whitespace, and silently trimming it would be the one thing this
    module refuses to do anywhere else: adjust a request instead of refusing it
    (CR #4). A padded name simply fails the token match below.

    ``None`` in, ``None`` out — an omitted field must reach the driver as the
    absence it was, not as an empty mapping some future driver reads as
    "send no headers".
    """
    if headers is None:
        return None
    if len(headers) > MAX_REQUEST_HEADERS:
        raise _invalid_options(f"{len(headers)} headers, over the {MAX_REQUEST_HEADERS} allowed")

    folded: dict[str, str] = {}
    total = 0
    for name, value in headers.items():
        key = name.lower()
        if not HEADER_NAME.match(key):
            raise _invalid_options(f"{name!r} is not a valid header name")
        # Every refusal names the header as the *issuer* spelled it, not as the
        # fold left it: the message is read by somebody grepping their own
        # publishing code, where `Host` will not be found under `host` (CR #12).
        if key in REFUSED_HEADERS or key.startswith(REFUSED_HEADER_PREFIX):
            raise _invalid_options(f"{name!r} is not a header Replicator will send")
        if key in folded:
            raise _invalid_options(f"{name!r} was given more than once, differing only in case")
        stripped = value.strip()
        if not HEADER_VALUE.match(stripped):
            raise _invalid_options(f"{name!r} has a value that cannot be sent verbatim")
        # +4 for the ": " and the CRLF the value costs on the wire, so the bound
        # measures what the origin will measure rather than the payload alone.
        #
        # Characters, counted against a bound stated in *bytes* — exact only
        # because both charsets above are US-ASCII, one byte each. Widen either
        # regex and this silently starts under-counting (CR #6).
        total += len(key) + len(stripped) + 4
        if total > MAX_REQUEST_HEADER_BYTES:
            raise _invalid_options(f"headers exceed the {MAX_REQUEST_HEADER_BYTES}-byte bound")
        folded[key] = stripped
    return folded


def _request_timeout(timeout_seconds: float | None, maximum: float) -> float | None:
    """Validate the command's timeout, or ``None`` for the driver's default.

    Bounded above because the consume path is serial — ``read`` takes
    ``count=1`` and the handler is awaited before the next poll — so a command's
    timeout is a lien on every *other* command in the group, not only its own.
    An unbounded value parks the worker for as long as the issuer likes, through
    the same unauthenticated capability the header guards answer to.

    Refused rather than clamped, for the reason the whole of #11 refuses rather
    than adjusts: a silently shortened timeout produces a failure the issuer
    cannot distinguish from a slow origin.
    """
    if timeout_seconds is None:
        return None
    if not math.isfinite(timeout_seconds) or timeout_seconds <= 0:
        raise _invalid_options(f"timeout_seconds={timeout_seconds!r} is not a duration")
    if timeout_seconds > maximum:
        raise _invalid_options(
            f"timeout_seconds={timeout_seconds} is over the {maximum}-second ceiling"
        )
    return timeout_seconds


def _invalid_options(detail: str) -> PermanentFetchError:
    """The one refusal both option guards raise.

    Built rather than raised so each call site reads as the ``raise`` it is, and
    so the reason cannot drift between them.
    """
    return PermanentFetchError(
        f"command request options refused: {detail}",
        reason=FailureReason.INVALID_REQUEST_OPTIONS,
    )


class CertificateVerifyError(RuntimeError):
    """The origin's TLS certificate failed verification (#296).

    Not transient, which would retry it forever: the origin sends the same chain on
    every retry until its operator fixes it, and each pending retry held the patching
    gate (#131) and told the issuer nothing. Not terminal either, which would close a
    whole host's fetches at once on a fault of *this* host's (a broken trust store, a
    skewed clock) and blame every origin. Left unclassified, so the delivery ceiling
    closes it ``handler_error``: the browser path's rule for ``ERR_CERT_*`` (#138 CR 15),
    and ``RenderDeadlineError``'s pattern.

    Covers every ``verify_code`` (an incomplete chain, expired, self-signed, an
    untrusted root, a hostname mismatch) and only ``ssl.SSLCertVerificationError``: a
    plain handshake ``ssl.SSLError`` includes the EOF and reset cases, which are transient.
    """


def _verify_failure(exc: BaseException) -> ssl.SSLCertVerificationError | None:
    """The verify failure anywhere in ``exc``'s chain, if there is one.

    Walks ``__context__`` as well as ``__cause__``: httpcore's pool re-raises its
    ``ConnectError`` ``from None``, so the ssl error survives as context alone
    (measured for #296, httpcore 1.0.9).
    """
    seen: set[int] = set()
    link: BaseException | None = exc
    while link is not None and id(link) not in seen:
        if isinstance(link, ssl.SSLCertVerificationError):
            return link
        seen.add(id(link))
        link = link.__cause__ if link.__cause__ is not None else link.__context__
    return None


def _raise_if_unverified(url: str, exc: BaseException) -> None:
    """Raise :class:`CertificateVerifyError` if a verify failure is anywhere in ``exc``'s chain."""
    failure = _verify_failure(exc)
    if failure is None:
        return
    # Only ``_ssl`` sets these two; a verify error built elsewhere has neither (CR 3).
    code = getattr(failure, "verify_code", None)
    message = getattr(failure, "verify_message", None) or str(failure)
    raise CertificateVerifyError(
        f"{url}{_failing_hop(url, exc)}: the origin's TLS certificate failed "
        f"verification (verify_code {code}: {message})"
    ) from exc


def _hop(exc: BaseException) -> httpx.URL | None:
    """The URL of the hop that raised, which ``AsyncClient`` attaches to a ``RequestError``."""
    try:
        return exc.request.url if isinstance(exc, httpx.RequestError) else None
    except RuntimeError:  # the getter raises when no request was attached
        return None


def _failing_hop(url: str, exc: BaseException) -> str:
    """``" (redirected to <hop>)"`` when a redirect hop failed, not the submitted URL (CR 1)."""
    hop = _hop(exc)
    return "" if hop is None or str(hop) == url else f" (redirected to {hop})"


async def _execute(
    fetcher: Fetcher,
    command: ContentFetchCommand,
    options: RequestOptions,
    completer: ChainCompletion | None,
) -> FetchResult:
    """One fetch, plus one retry when the completer fixed an incomplete chain (#298).

    Only for the codes an intermediate can fix (``tls.CHAIN_CODES``), only for the hop
    that failed, and only once: a retry that fails again is left to ``_fetch``'s arms,
    which make it #296's ``CertificateVerifyError``. The failed attempt never got past
    its handshake, so the origin had seen no request; the retry is its first.
    """
    effect = FetchContent(command.url, headers=options.headers, timeout=options.timeout)
    try:
        return await fetcher.execute(effect)
    except httpx.RequestError as exc:
        failure = _verify_failure(exc)
        if (
            completer is None
            or failure is None
            or getattr(failure, "verify_code", None) not in CHAIN_CODES
        ):
            raise
        hop = _hop(exc) or httpx.URL(command.url)
        if not await completer.complete(hop.host, hop.port or 443):
            raise
    return await fetcher.execute(effect)


async def _fetch(
    fetcher: Fetcher,
    command: ContentFetchCommand,
    options: RequestOptions,
    *,
    deadline_seconds: float,
    credentials: tuple[Resolved, ...] = (),
    completer: ChainCompletion | None = None,
) -> FetchResult:
    """Fetch the command's URL, mapping httpx's failures into the loop's vocabulary.

    httpx's exception hierarchy is disjoint from the builtin ``ConnectionError`` /
    ``TimeoutError`` the loop already treats as transient, so an unmapped
    ``ConnectError`` would land in the loop's *unclassified* branch and consume
    the delivery ceiling — an origin down for a few reclaims could dead-letter a
    perfectly good command.

    ``InvalidURL`` and ``UnsupportedProtocol`` are the exceptions: a URL that is
    not a URL will not become one on the next reclaim.

    **A TLS error after the handshake is transient too (#173).** httpcore maps a
    handshake's ``ssl.SSLError`` to ``ConnectError``, but not one a later read or
    write raises, and anyio converts only the EOF and syscall cases — so a record
    failing its MAC mid-response arrives raw, and ``ssl.SSLError`` is an
    ``OSError`` the loop does not retry. co-core's ``RetryAsyncTransport`` maps it
    to ``ReadError``, and is not mounted here: its re-sends and ``Retry-After``
    sleeps would hit the origin behind the host pacer's back and duplicate the
    reclaim's retry, and its own deadline would compete with this one.

    **A certificate that fails verification is not (#296):** :class:`CertificateVerifyError`,
    left to the delivery ceiling, from either arm. **Unless an intermediate fixes it
    (#298):** ``completer`` is given the chain once, and the fetch retried once, inside
    this deadline (:func:`_execute`).

    **The whole fetch runs under one deadline (#104).** ``options.timeout`` is
    httpx's, and httpx applies it per operation — connect, pool, write, and each
    read — so it never bounded a fetch: a body trickling in under the read
    timeout, or a chain of redirects each inside it, held this serial consume
    path for as long as the origin kept going. ``deadline_seconds``
    (``REPLICATOR_MAX_FETCH_SECONDS``) is around everything the driver does,
    which since #95 includes the destination guard's resolve on every hop.

    **Under ``render="browser"`` the expiry is unclassified instead** (#63, operator
    call 4): :class:`RenderDeadlineError`, capture's. A render that overran once
    overruns again, and retrying it transiently would re-spend a whole render on
    this serial path every reclaim, forever; the delivery ceiling closes it as
    ``handler_error``.

    Otherwise transient when it fires, like the per-operation timeouts it sits above, and
    only when it is *this* deadline that fired: ``expired()`` tells it apart from
    a ``TimeoutError`` raised inside the fetch, which keeps its own type and
    message. Cancelling abandons the fetch cleanly — httpx closes the connection
    rather than returning it to the pool — and a resolve in the executor is left
    to finish on its own, as #100 already accepts.
    """
    try:
        with command_scope(credentials):
            async with asyncio.timeout(deadline_seconds) as deadline:
                return await _execute(fetcher, command, options, completer)
    except (httpx.UnsupportedProtocol, httpx.InvalidURL) as exc:
        raise PermanentFetchError(
            f"{command.url} is not fetchable: {exc}", reason=FailureReason.NOT_FETCHABLE
        ) from exc
    except httpx.HTTPError as exc:
        _raise_if_unverified(command.url, exc)
        raise TransientFetchError(f"{command.url} failed to fetch: {exc}") from exc
    except ssl.SSLError as exc:
        _raise_if_unverified(command.url, exc)
        raise TransientFetchError(f"{command.url} failed over TLS: {exc}") from exc
    except TimeoutError as exc:
        if not deadline.expired():
            raise
        if options.render == RENDER_BROWSER:
            raise RenderDeadlineError(
                f"{command.url}: the render overran REPLICATOR_MAX_FETCH_SECONDS "
                f"({deadline_seconds:g}s)"
            ) from exc
        raise TransientFetchError(
            f"{command.url} did not finish within the {deadline_seconds}-second fetch deadline "
            f"(REPLICATOR_MAX_FETCH_SECONDS)"
        ) from exc


def _refuse_if_held(holds: HoldBook, command: Paced, reason: str) -> None:
    """Close the command if its host is held, before anything is sent (#390).

    ``reason`` is the calling stream's own ``origin_refused``: ``pace`` serves fetch and
    capture, whose vocabularies are separate enums.

    A hold that can't be read parks the command. Reading it as "not held" could ask an
    origin that has refused us. Left unclassified, one bad mode on the holds directory
    would dead-letter every fetch at the delivery ceiling.
    """
    try:
        host = urlsplit(command.url).hostname
    except ValueError:
        return  # unfetchable, which the driver says better
    if host is None:
        return
    try:
        held = holds.held(host)
    except OSError as exc:
        raise TransientFetchError(
            f"{command.url}: can't read the hold for {host}, so can't say it isn't held: {exc}"
        ) from exc
    if held is None:
        return
    # The only operator-facing record of this command: the close leaves no DLQ entry.
    logger.warning(
        "refused a command for a held host; nothing was sent",
        extra={
            "command_id": command.command_id,
            "url": command.url,
            "host": held.host,
            "held_since": held.held_at,
            "hold_status": held.status,
            "hold_file": str(holds.file_for(host)),
        },
    )
    raise CompletedWithoutBlobError(f"{command.url}: {held.refusal}", reason=reason)


async def pace(
    pacer: HostPacer,
    command: Paced,
    *,
    holds: HoldBook,
    held_reason: str,
    stop: asyncio.Event,
    park_above_seconds: float,
) -> float:
    """Refuse a held host (#390), else give the origin its space before asking it (#12).

    The hold is checked before any wait, so a held host is refused now rather than parked
    behind its own escalation, and again after the last one, because another command may
    have held the host meanwhile.

    Returns the seconds actually waited, for the success line to report.

    Two ways to spend a wait, split by duration, because neither is correct
    alone on a serial consume path:

    * **Sleep** a short one. The consume path is serial, so a sub-second pause
      costs the group a sub-second pause — the same order as the fetch it is
      about to do, and far cheaper than a reclaim round-trip.
    * **Park** a long one, transiently, so the message returns via
      ``claim_stale`` like a command over the disk ceiling. Sleeping instead
      would hold every *other* host's commands behind this one origin's
      politeness, and hold a SIGTERM behind it too.

    Parking cannot express a wait shorter than ``REPLICATOR_CLAIM_MIN_IDLE_MS``
    (60 s by default), which is the whole reason the sleep branch exists: the
    normal interval is a second, and a park-only implementation would pace every
    host at 1/60th of the rate the cluster runs at today. Silently, and in the
    safe direction, which is what would have made it easy to ship.

    Transient in both directions — a paced command has done nothing wrong, and
    burning its delivery ceiling on politeness would dead-letter perfectly good
    work.
    """
    _refuse_if_held(holds, command, held_reason)
    # A loop, not one check (#138 CR 14): fetch and capture share this pacer, so
    # whoever wakes second finds the host freshly stamped and waits again. The
    # read and the record have no await between them, which is what makes the
    # pair atomic on one event loop. The *total* is held to the park bound, so the
    # pacing term in broker's stop-budget sum still covers it.
    waited = 0.0
    while (wait := pacer.wait_seconds(command.url)) > 0:
        if waited + wait > park_above_seconds:
            raise TransientFetchError(
                f"{command.url} is inside its host's {wait:.1f}-second politeness window; "
                f"leaving it for the next reclaim"
            )
        # INFO, and only on the branch that actually waits (CR #13). At DEBUG this
        # was invisible under the root INFO level; on every command it repeated a
        # gauge that changes only when the corpus does. Here it appears exactly when
        # the mechanism acts, which is when an operator wants it, and carries
        # `tracked_hosts` as the periodic-ish gauge that has nowhere better to live —
        # the sweep's line is the other candidate, and it is silent on an idle tree.
        logger.info(
            "waiting out a host's politeness window",
            extra={
                "command_id": command.command_id,
                "wait_seconds": wait,
                "tracked_hosts": pacer.tracked_hosts,
            },
        )
        await park(stop, wait)
        # park returns early on SIGTERM, and an interrupted wait is not an elapsed
        # one — the origin has had no space. The message stays in the PEL, which is
        # where a command interrupted mid-flight belongs anyway.
        if stop.is_set():
            raise TransientFetchError(
                f"{command.url} was still inside its host's politeness window when the "
                f"worker began stopping"
            )
        waited += wait
    # No await between this and the record, as between the last read and it.
    if waited:
        _refuse_if_held(holds, command, held_reason)
    pacer.record(command.url)
    return waited


def report_rate_limited(
    pacer: HostPacer,
    command: Paced,
    status_code: int,
    headers: dict[str, str],
    *,
    now: datetime,
) -> None:
    """Tell the pacer this origin asked for later, so its siblings slow down too (#25).

    The gap the Phase 4 cutover opened. Watcher escalated on the 429s its own
    fetch path saw; that path became a publish path, and on this side a 429 was
    only ever a ``TransientFetchError`` — the one command that hit it came back a
    minute later and every *other* command to the same host kept the original
    spacing. Nothing else in the cluster can see this: a 429 produces no fact
    (transient failures are non-terminal by design), so the issuer cannot react
    even in principle.

    A no-op on every other status. Called before ``_raise_for_status`` because the
    classifier does not return on these two, and ordering it first costs nothing
    on the paths that do.
    """
    if status_code not in _RATE_LIMIT_STATUSES:
        return
    retry_after = _retry_after_seconds(headers.get("retry-after"), now)
    interval = pacer.report_rate_limited(command.url, retry_after_seconds=retry_after)
    # WARNING rather than INFO: an origin refusing is an operator-visible
    # condition, and this is the only surface it gets — there is no fact, and the
    # transient raise below is indistinguishable in the journal from a timeout.
    logger.warning(
        "the origin asked to be asked less often; raising this host's interval",
        extra={
            "command_id": command.command_id,
            "url": command.url,
            "status_code": status_code,
            "interval_seconds": interval,
            "retry_after_seconds": retry_after,
        },
    )


def _retry_after_seconds(value: str | None, now: datetime) -> float | None:
    """A ``Retry-After`` header as seconds from ``now``, or ``None`` if unusable.

    Both wire forms, because RFC 9110 §10.2.3 defines both and origins send both:
    ``delay-seconds`` (``Retry-After: 120``) and an HTTP-date (``Retry-After: Wed,
    01 Jan 2025 01:00:00 GMT``). Reading only the first silently discards the
    origin's number on the second and falls back to guessing.

    **Never raises.** An unparseable value is an origin being sloppy, and turning
    that into an unhandled exception here would convert "the origin is busy" into
    an unclassified handler failure retried to the delivery ceiling. ``None`` is
    the same answer the pacer gives an absent header: fall back to the multiplier.

    ``delay-seconds`` is ``1*DIGIT``, so ``1.5`` and ``1e3`` are not legal and are
    better read as "no evidence" than accepted leniently. The grammar is checked
    explicitly rather than left to ``int()``, which is looser than the claim in
    three ways (CR #16): it accepts PEP 515 underscores (``1_0`` → ten, a *wrong*
    number rather than a rejected one), any Unicode decimal digit (``١٢٣`` → 123),
    and a leading sign. ``isascii() and isdigit()`` is the whole of ``1*DIGIT`` and
    excludes all three — ``isdigit()`` alone would still admit ``²``.

    A negative or already-past value can only arrive as an HTTP-date now, and is
    returned as-is for the pacer to read as no evidence — the clamp belongs with
    the ceiling, in one place, rather than half here.

    ``now`` is passed rather than read, because the pacer's clock is monotonic and
    an HTTP-date is wall-clock; the handler is the only layer holding both.
    """
    if value is None:
        return None
    value = value.strip()
    if not value:
        return None
    if value.isascii() and value.isdigit():
        return float(value)
    try:
        when = parsedate_to_datetime(value)
    except (TypeError, ValueError):
        return None
    if when.tzinfo is None:
        # An RFC 5322 ``-0000`` means "zone unknown" and arrives naive, which
        # would raise on subtraction. Everything in this service is UTC.
        when = when.replace(tzinfo=UTC)
    return (when - now).total_seconds()


async def in_store[T](awaitable: Awaitable[T]) -> T:
    """Run a storage call, classifying what the provider says when it fails (CR #3).

    The local backend raises ``OSError`` and the object store raises the SDK's
    errors, and neither was anything the loop recognized — so a GCS 503 while
    storing bytes was an *unclassified* failure, which burns ``times_delivered``
    and dead-letters the command after a handful of reclaims. A routine provider
    blip turned into DLQ'd fetches and a ``handler_error`` fact, for work that a
    retry would have completed.

    **Only the transient half is claimed here, deliberately.** 5xx, 408/429 and
    anything with no status at all — a local ``OSError``, a socket dying — become
    ``TransientFetchError``: the command stays in the PEL, exempt from the
    delivery ceiling, and returns via ``claim_stale``. A terminal provider status
    (a 403 on a misprovisioned temp bucket) is left *unclassified* on purpose,
    which is the existing path: a few reclaims, then the DLQ with
    ``handler_error``. That is the right shape for a host misconfiguration — it
    gives an operator the reclaim window to fix the grant, and the command then
    succeeds rather than having been closed against an issuer who cannot act on
    it anyway. Naming it on the wire instead would mean a new ``FailureReason``
    token, which is a contract edit (``docs/contracts/…-reference.md``) and not
    one to make in passing.

    A full or read-only disk lands on the transient branch for the same reason it
    always did: another worker on another host may well succeed.
    """
    try:
        return await awaitable
    except Exception as exc:
        # No passthrough arm for the ``*FetchError`` family: nothing a
        # ``BlobStore`` raises belongs to it, and a branch guarding against a
        # store that might one day raise the consume path's own vocabulary is a
        # line coverage would keep reporting as unreached forever.
        if is_terminal_provider_status(exc):
            raise
        raise TransientFetchError(
            f"temp storage is unavailable: {type(exc).__name__}: {exc}"
        ) from exc


def raise_for_ceiling(usage: BlobUsage, ceiling_bytes: int | None) -> None:
    """Stop fetching once the blob tree has grown past what this deployment holds.

    ``None`` means this deployment has no such bound to enforce — the
    object-store backend (#7), where the bytes are not on a disk anyone shares
    and nothing re-measures what is held. Skipping the check there is not a
    relaxation: the alternative is a running estimate that only ever rises,
    against a ceiling nothing can bring it back under.

    Backpressure rather than reaping. Freeing space by deleting blobs still
    inside their TTL would convert a local disk problem into a ``blob_uri`` that
    cannot be opened in another repo — the one failure mode with no local
    symptom. Refusing the work instead is visible immediately and loses nothing.

    Transient on purpose: transient failures are exempt from the delivery
    ceiling, so the command stays in the PEL and returns via ``claim_stale``
    once a sweep brings the tree back under. Checked before the fetch, since the
    bytes are resident the moment the driver returns them.
    """
    if ceiling_bytes is None:
        return
    if usage.is_over(ceiling_bytes):
        raise TransientFetchError(
            f"blob directory holds {usage.total_bytes} bytes, "
            f"at or over the {ceiling_bytes}-byte ceiling"
        )


def _raise_for_size(result: FetchResult, command: ContentFetchCommand, maximum: int) -> None:
    """Refuse a body too large to keep, before it reaches the blob directory.

    The second of two checks since #104, and the one that sees the *decoded* body.
    The worker's fetch client stops reading a body at the same ceiling on the wire
    (``BodyCeilingTransport``), which bounds memory; a compressed body is decoded
    after that count, so this is where its real size is judged.
    """
    if len(result.content) <= maximum:
        return
    raise PermanentFetchError(
        f"{command.url} returned {len(result.content)} bytes, over the {maximum}-byte ceiling",
        reason=FailureReason.TOO_LARGE,
    )


def _raise_for_status(result: FetchResult, command: ContentFetchCommand) -> None:
    """Turn a captured non-2xx status into the loop's outcome vocabulary.

    ``is_2xx`` and not ``is_success`` is the body-presence predicate: a 304 Not
    Modified reports ``is_success`` while carrying an empty body, and it reaches
    us on the *default* path — httpx only follows the redirects that carry a
    ``Location``. Storing that would content-address the empty string.

    **A 304 is classified on its status alone, and its body is ignored.** RFC 9110
    forbids one, but an origin that sends anyway must not change the outcome —
    branching on the body would make the answer depend on a field the status has
    already settled. The ``is_2xx`` guard above is what keeps those bytes out of
    the store, and that is deliberate rather than incidental: a 304's body is not
    the resource, so content-addressing it would mint a fingerprint for
    something no issuer asked for.

    Three outcomes, not two, since #17: a 304 is neither a failure nor a success
    but a **completed command with no blob**, so it raises the sibling type and
    the loop publishes-and-acks rather than dead-lettering. Everything else
    non-2xx and non-retryable — 412 included, since a failed precondition on a
    GET is the issuer's error — stays ``http_status``.

    The co-core fetch driver captures non-2xx into the result rather than
    raising, so this is the only place a status becomes an outcome.
    """
    if result.is_2xx:
        return
    detail = f"{command.url} returned HTTP {result.status_code}"
    if result.status_code == _NOT_MODIFIED:
        _log_not_modified(command)
        raise CompletedWithoutBlobError(
            detail, reason=FailureReason.NOT_MODIFIED, status_code=result.status_code
        )
    if result.status_code >= 500 or result.status_code in _RETRYABLE_STATUSES:
        raise TransientFetchError(detail)
    # The status rides as a field, not only in the message: it is the one datum a
    # 4xx fetch_failed carries that the reason token cannot express, and it is
    # what an issuer's per-domain backoff branches on (#9).
    raise PermanentFetchError(
        detail, reason=FailureReason.HTTP_STATUS, status_code=result.status_code
    )


def _log_not_modified(command: ContentFetchCommand) -> None:
    """Say whether this 304 was asked for — WARNING when it was not (#17).

    An **unbidden** 304 is an origin behaving oddly, and until #17 that signal was
    carried by accident: every 304 dead-lettered, so it landed on an operator
    surface. Now that the bidden case closes cleanly and — wherever conditional
    GET is in use — routinely, the level is the only thing left to carry the
    distinction, and it costs three lines to keep.

    Read off ``command.headers`` rather than the folded request map because the
    fold refuses as well as folds: this runs after a fetch has already gone out,
    and a reporting line must not be able to raise. Case is folded here for the
    same reason ``_request_headers`` folds it — an issuer spelling it
    ``If-None-Match`` asked for this 304 exactly as much as one spelling it
    lowercase.
    """
    validators = sorted({name.lower() for name in (command.headers or {})} & _VALIDATOR_HEADERS)
    context = {
        "command_id": command.command_id,
        "url": command.url,
        "validators": validators,
    }
    if validators:
        logger.info("the origin reports the content unchanged", extra=context)
        return
    logger.warning(
        "the origin reports the content unchanged for a request that sent no validator",
        extra=context,
    )


def _folded_headers(result: FetchResult) -> dict[str, str]:
    """The response headers, keyed lowercase, folded once for every reader.

    Case-folded rather than trusting the names to arrive lowercased. httpx does
    normalize, but ``FetchResult.headers`` is typed as a plain
    ``Mapping[str, str]`` with no such guarantee, and the failure mode of
    assuming it — every response silently typed ``application/octet-stream``,
    every validator silently absent — is quiet enough to survive a long time.

    **Single-valued mapping assumed.** Two names differing only by case collapse
    to the last one seen, where HTTP semantics say repeated field lines are
    comma-joined. Unreachable through the co-core driver, which builds
    ``headers`` from an httpx ``Headers`` already collapsed to one value per
    name, so this is a note rather than a fix: a future driver handing over raw
    multi-value headers would silently discard the earlier ones, and three
    fields depend on this fold now rather than one.
    """
    return {name.lower(): value for name, value in result.headers.items()}


def _passthrough(headers: dict[str, str], name: str) -> str | None:
    """A header's value verbatim, or ``None`` when the origin sent nothing usable.

    Verbatim is the contract, not laziness: ``etag`` and ``last_modified`` are
    replayed unparsed in a conditional GET's ``If-None-Match`` /
    ``If-Modified-Since`` (cannobserv#272), and a parse/re-serialize round trip
    can hand the origin a value it never sent. The ETag's ``W/`` prefix and its
    quotes are part of the value.

    ``None`` and a value are a distinction an issuer branches on, so a blank or
    whitespace-only header reads as absent rather than propagating ``""``.
    Surrounding whitespace is optional whitespace per RFC 9110 and not part of
    the value, so stripping it is not a modification.

    Over :data:`MAX_HEADER_VALUE_LENGTH` the value is dropped — see the constant.

    This is the whole rule for ``content_type_raw``. The two validators take a
    second filter on top of it, in :func:`_replayable`.
    """
    value = headers.get(name, "").strip()
    if not value or len(value) > MAX_HEADER_VALUE_LENGTH:
        return None
    return value


def _replayable(headers: dict[str, str], name: str) -> str | None:
    """A validator's value, or ``None`` when Replicator could not send it back.

    The publish path and the request guard must agree on what a header value may
    be, or Replicator emits a validator it will itself refuse (#60). ``etag`` and
    ``last_modified`` exist to be replayed in a conditional GET's
    ``If-None-Match`` / ``If-Modified-Since``, and :data:`HEADER_VALUE` refuses
    anything outside printable US-ASCII on the way out — obs-text because httpx
    encodes header values as ASCII and raises rather than sending them, interior
    HTAB because ``.strip()`` reaches only the ends.

    Publishing one is worse than wasting a request. The refusal is
    ``invalid_request_options``: pre-request and terminal, so an issuer that
    stores what we handed it re-derives the same unsendable value every cycle and
    never fetches that URL again, until it clears its stored validators on its own
    initiative (#58).

    Dropped rather than repaired, the same posture as the over-length case and
    for the same shape of reason. There is the value the origin sent and there is
    nothing; a *scrubbed* ETag is neither, and it fails the same way a truncated
    one does — it is a value the origin never sent, so it can never match, and
    the issuer believes it asked conditionally while the origin answers 200 every
    time. See :data:`MAX_HEADER_VALUE_LENGTH` for that argument in full.
    """
    value = _passthrough(headers, name)
    if value is None or not HEADER_VALUE.match(value):
        return None
    return value


def _media_type(headers: dict[str, str]) -> str:
    """The response's media type, normalized, or the generic fallback.

    The ``charset`` parameter describes the bytes' *encoding*, not their type, so
    it is dropped: a consumer grouping facts by media type must not see
    ``text/html`` and ``text/html; charset=utf-8`` as two different kinds of
    thing. Case is normalized for the same reason — RFC 9110 makes the type and
    subtype case-insensitive, and origins are inconsistent about it.

    Reads the same bounded value ``_passthrough`` does, so an absurd
    ``Content-Type`` cannot reach the fact through the normalized channel after
    being refused on the raw one. An absent, blank, parameter-only, or dropped
    header falls back rather than propagating an empty ``media_type``.

    This is a *second channel*, not a replacement: ``content_type_raw`` keeps
    what normalization discards, because Watcher stores the verbatim header as an
    observed fact (watcher#168) and reads ``application/octet-stream`` as
    "unknown, guess from the URL" — a meaning the fallback must not manufacture
    on the raw side.
    """
    header = _passthrough(headers, "content-type") or ""
    return header.split(";")[0].strip().lower() or DEFAULT_MEDIA_TYPE
