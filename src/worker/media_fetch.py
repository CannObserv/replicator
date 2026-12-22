"""Media downloads to scratch disk, the Invintus lookup, and the host holds (#362).

**Every request goes through the destination guard** (#89, #95): the client is
built on ``GuardedTransport``, with redirects followed here, hop by hop, so each
hop is paced, checked against the holds and guarded. The body is streamed to a
scratch file and hashed as it arrives, never held in memory.

**The media ceiling** (archiver#410 §5) is checked before the body when a size is
announced, and enforced while streaming. A file past it is abandoned and deleted:
``media_too_large``. Before a download, the scratch filesystem must hold the
announced size plus ``REPLICATOR_MEDIA_DISK_RESERVE_BYTES``. A shortfall is
transient: the command waits for room, nothing closes.

**A download survives a stop** (#371). The body streams to ``<name>.part`` beside a
record of its URL and validator (``<name>.part.json``); a finished file is renamed to
``<name>`` beside a record of its digest (``<name>.json``). The next delivery re-hashes
a finished file instead of fetching it, and resumes a partial with ``Range`` and
``If-Range``, appending only to a ``206`` whose ``Content-Range`` starts at the kept
size and whose strong ``ETag`` (else ``Last-Modified``) is the recorded one. Anything
else restarts the file, so two encodes TVW published under one eventID (cli#1576) are
never spliced. The sha256 is always of the whole file. A file that fails
(``FileFailed``) takes its partial with it.

**Invintus is the operator's politeness** (archiver#410 §7):

- at most one request a second to each Invintus host, whatever the fetch policy says;
- every media request identifies as ``co-replicator/1.0``;
- the **first** 429 or 503 from any Invintus host, or 403 from its API, *holds* that
  host: a file under ``REPLICATOR_MEDIA_HOLDS_DIR`` an operator removes to clear it.
  The request is not retried, and it answers ``origin_refused``. A held host is
  refused before any request, so the next command stops too.

**More than one command at a time** (#370) shares this one fetcher, so what it checks
it also claims, with no ``await`` between the two:

- a host's pace runs under that host's lock: the Invintus slot and the pacer's wait
  are taken by one request at a time, never measured by two and spent by both;
- each Invintus host serves ``INVINTUS_DOWNLOADS_PER_HOST`` downloads at once; the
  rest wait their turn inside their own deadline;
- scratch space is claimed (``room``), not only checked: a download's claim shrinks
  as its bytes land, an encode's is held until it ends, and ``free`` counts neither
  twice.

Elsewhere, a 429 escalates the shared ``HostPacer`` as a fetch's does, and 408, 429
and 5xx are retried in-handler a bounded number of times before the command is left
pending (``TransientMediaError``). In-handler, because the media group's reclaim
idle outlasts its deadline: a retry through the PEL would come back in hours.
"""

import asyncio
import contextlib
import hashlib
import json
import os
import re
import shutil
import time
import weakref
from collections.abc import AsyncGenerator, Awaitable, Callable, Generator, Mapping
from dataclasses import dataclass
from datetime import UTC, date, datetime
from pathlib import Path
from urllib.parse import urljoin, urlsplit

import httpx

from src.core.errors import (
    FailureReason,
    MediaReason,
    PermanentFetchError,
    PermanentMediaError,
    TransientFetchError,
    TransientMediaError,
)
from src.core.logging import get_logger
from src.worker.egress import DestinationGuard
from src.worker.media_plan import Invintus
from src.worker.pacing import HostPacer

logger = get_logger(__name__)

# The operator's name for Replicator on the wire (archiver#410 §7).
USER_AGENT = "co-replicator/1.0"

INVINTUS_API_HOST = "api.v3.invintus.com"
INVINTUS_API_URL = f"https://{INVINTUS_API_HOST}/v2/Event/getDetailed"
# The fallback when getDetailed names no hash (#395): the event's day, matched by eventID.
# Observo's TVW research found the rows' downloads and the paging names
# (``resultMax``/``resultPage``); the endpoint has no event filter.
INVINTUS_SEARCH_URL = f"https://{INVINTUS_API_HOST}/v2/Search/general"
INVINTUS_SEARCH_PAGE_SIZE = 100
# Pages of one day asked at most: 500 events, against 11 on 2023-05-24.
INVINTUS_SEARCH_MAX_PAGES = 5
INVINTUS_DOWNLOAD_ROOT = "https://m-download.invintus.com"
# Invintus's public embedder credentials, as its web player sends them and as Gate B
# and Observo do (CannObserv/cli scripts/gate_b.py; observo docs/providers/tvw.md).
# Public, so a constant; sent to the API host only, never across a redirect (CR 15).
INVINTUS_EMBEDDER_KEY = "7WhiEBzijpritypp8bqcU7pfU9uicDR"
_INVINTUS_HEADERS = {"authorization": "embedder", "wsc-api-key": INVINTUS_EMBEDDER_KEY}
# Seconds between two requests to one Invintus host.
INVINTUS_INTERVAL_SECONDS = 1.0
# Downloads one Invintus host serves this worker at once (#370). A pace governs request
# starts; N multi-GB bodies are N long connections, which archiver#410 never agreed to.
# The operator's rule, so a constant beside the interval, not a host setting.
INVINTUS_DOWNLOADS_PER_HOST = 1
# The statuses that stop Invintus, and hold the host they came from.
_INVINTUS_STOPS = frozenset({429, 503})
_RETRYABLE = frozenset({408, 429})
_MAX_REDIRECTS = 10
_CHUNK = 1024 * 1024
# A politeness wait longer than this, in all, is left to the next attempt.
_MAX_PACE_SECONDS = 300.0
# The default in-handler retry spacing: three attempts in all.
DEFAULT_RETRY_DELAYS = (30.0, 120.0)
_HASH = re.compile(r"[A-Za-z0-9_-]{1,128}\Z")
_DETAIL_CHARS = 300


def is_invintus(host: str | None) -> bool:
    """Whether ``host`` is Invintus's, and so paced and held by the operator's rules."""
    host = (host or "").lower()
    return host == "invintus.com" or host.endswith(".invintus.com")


class FileFailed(Exception):
    """One file could not be fetched, for a reason that will not change on a retry.

    Per file, not per command: the handler decides whether it closes the command or
    only the outputs that needed this file.
    """

    def __init__(
        self, message: str, *, reason: MediaReason, status_code: int | None = None
    ) -> None:
        super().__init__(message)
        self.reason = reason
        self.status_code = status_code


class _Retryable(Exception):
    """A failure worth another attempt: a 5xx, 408, a non-Invintus 429, a dropped socket."""


class _Restart(Exception):
    """The origin would not continue the kept partial: drop it and fetch from zero."""


@dataclass(frozen=True, slots=True)
class Hold:
    """A held host: what stopped it, and when."""

    host: str
    status: int
    held_at: str
    detail: str


class HoldBook:
    """The held hosts, one file each, so a hold outlives a restart.

    Written only here; removed only by an operator (``rm <dir>/<host>``). Read on every
    request, so a cleared hold takes effect on the next one without a restart.
    """

    def __init__(self, directory: Path) -> None:
        self._directory = directory

    def _path(self, host: str) -> Path:
        # A host is DNS characters; anything else never names a file here.
        if not re.fullmatch(r"[a-z0-9.-]{1,253}", host) or host.startswith("."):
            raise ValueError(f"not a host name: {host!r}")
        return self._directory / host

    def held(self, host: str) -> Hold | None:
        try:
            raw = self._path(host.lower()).read_text(encoding="utf-8")
        except (FileNotFoundError, ValueError):
            return None
        try:
            data = json.loads(raw)
            return Hold(
                host=host,
                status=int(data.get("status", 0)),
                held_at=str(data.get("held_at", "")),
                detail=str(data.get("detail", "")),
            )
        except (ValueError, TypeError, AttributeError):
            # A file an operator hand-edited still holds the host.
            return Hold(host=host, status=0, held_at="", detail=raw[:_DETAIL_CHARS])

    def hold(self, host: str, *, status: int, detail: str) -> None:
        path = self._path(host.lower())
        self._directory.mkdir(parents=True, exist_ok=True)
        record = {
            "host": host.lower(),
            "status": status,
            "held_at": datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%S.%fZ"),
            "detail": detail[:_DETAIL_CHARS],
            "clear": f"rm {path}",
        }
        tmp = path.with_name(f".{path.name}.tmp")
        tmp.write_text(json.dumps(record, indent=2) + "\n", encoding="utf-8")
        os.replace(tmp, path)
        logger.error(
            "held a media host until an operator clears it",
            extra={"host": host, "status": status, "hold_file": str(path)},
        )


@dataclass(frozen=True, slots=True)
class Downloaded:
    """One file on scratch disk, as received."""

    url: str
    path: Path
    sha256: str
    size_bytes: int
    content_type: str | None
    fetched_at: datetime


@dataclass(frozen=True, slots=True)
class InvintusMedia:
    """What the Invintus lookup names: the video and its separately published audio.

    ``video_url`` is ``None`` when the lookup named an ``audioDownload`` and no thumbnail
    to derive the video from: the video outputs then fail ``extractor_failed``.
    """

    video_url: str | None
    audio_url: str


def _invintus_https(named: object) -> str | None:
    """``audioDownload`` if it is ``https`` on an Invintus host, else ``None`` (CR 16).

    Only those hosts keep the 1 request a second floor and the first-429 hold; any
    other URL is ignored, logged, and the hash-derived MP3 used instead.
    """
    if not isinstance(named, str) or not named:
        return None
    try:
        parts = urlsplit(named)
    except ValueError:
        parts = None
    if parts is not None and parts.scheme == "https" and is_invintus(parts.hostname):
        return named
    logger.warning(
        "an Invintus audioDownload off an Invintus https host was ignored",
        extra={"audio_download": named[:200]},
    )
    return None


def hash_of_thumbnail(thumbnail: object) -> str | None:
    """The media hash a ``videoThumbnail`` URL names: its last segment, without extension.

    cli#1576: ``getDetailed`` names no download, and the thumbnail's hash names both.
    """
    if not isinstance(thumbnail, str) or not thumbnail:
        return None
    path = urlsplit(thumbnail).path
    if ".." in path:
        return None
    leaf = path.rsplit("/", 1)[-1]
    stem = leaf.split(".", 1)[0]
    return stem if _HASH.fullmatch(stem) else None


def hash_of_download(named: object, suffix: str) -> str | None:
    """The media hash a ``<hash><suffix>`` download URL names, whatever its host (#395).

    Only the leaf is read: a ``Search/general`` row's own URLs are the dead S3 bucket
    (cli#1576) or a Fastly host that skips the Invintus floor, and are never fetched.
    """
    if not isinstance(named, str) or not named:
        return None
    try:
        path = urlsplit(named).path
    except ValueError:
        return None
    if ".." in path:
        return None
    leaf = path.rsplit("/", 1)[-1]
    if not leaf.endswith(suffix):
        return None
    stem = leaf[: -len(suffix)]
    return stem if _HASH.fullmatch(stem) else None


def _event_day(start: object) -> str | None:
    """``YYYY-MM-DD`` of getDetailed's ``startDateTime`` (Pacific, no zone marker), or None."""
    if not isinstance(start, str):
        return None
    match = re.match(r"(\d{4}-\d{2}-\d{2})(?:[ T]|\Z)", start)
    if match is None:
        return None
    try:
        date.fromisoformat(match.group(1))
    except ValueError:
        return None
    return match.group(1)


def _event_row(answer: object, source: Invintus) -> dict | None:
    """The ``Search/general`` row of ``source``'s event, by ``eventID`` and ``clientID``."""
    rows = answer.get("data") if isinstance(answer, dict) else None
    for row in rows if isinstance(rows, list) else ():
        if (
            isinstance(row, dict)
            and row.get("eventID") == source.event_id
            and row.get("clientID") == source.client_id
        ):
            return row
    return None


class Room:
    """Scratch space claimed and not yet written (#370): what ``free`` can't see yet."""

    __slots__ = ("needed", "remaining")

    def __init__(self, needed: int) -> None:
        self.needed = needed
        self.remaining = needed

    def wrote(self, written: int) -> None:
        """``written`` bytes of it are on disk, where ``statvfs`` already counts them."""
        self.remaining = max(self.needed - written, 0)


class MediaFetcher:
    """Downloads and lookups for one worker, shared by its media loops and fetch's pacer."""

    def __init__(
        self,
        *,
        client: httpx.AsyncClient,
        pacer: HostPacer,
        holds: HoldBook,
        guard: DestinationGuard,
        max_bytes: int,
        disk_reserve_bytes: int,
        stop: asyncio.Event,
        sleep: Callable[[float], Awaitable[None]] | None = None,
        retry_delays: tuple[float, ...] = DEFAULT_RETRY_DELAYS,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._client = client
        self._pacer = pacer
        self.holds = holds
        self.guard = guard
        self.max_bytes = max_bytes
        self._reserve = disk_reserve_bytes
        self._stop = stop
        self._sleep = sleep or self._stop_aware_sleep
        self._retry_delays = retry_delays
        self._clock = clock
        self._invintus_last: dict[str, float] = {}
        # Per host, alive while a pace holds or awaits it.
        self._pace_locks: weakref.WeakValueDictionary[str, asyncio.Lock] = (
            weakref.WeakValueDictionary()
        )
        self._download_slots: dict[str, asyncio.Semaphore] = {}
        self._claims: set[Room] = set()

    async def _stop_aware_sleep(self, seconds: float) -> None:
        with contextlib.suppress(TimeoutError):
            async with asyncio.timeout(seconds):
                await self._stop.wait()

    def _check_stop(self) -> None:
        if self._stop.is_set():
            raise TransientMediaError("the worker is stopping; the command stays pending")

    # Politeness.

    def refuse_if_held(self, url: str) -> None:
        """``origin_refused`` for a URL whose host is held, before any request."""
        host = (urlsplit(url).hostname or "").lower()
        held = self.holds.held(host) if host else None
        if held is not None:
            # A YouTube challenge has no status (#384): its detail says what held it.
            why = f"HTTP {held.status}" if held.status else (held.detail or "HTTP ?")
            raise FileFailed(
                f"{host} is held since {held.held_at or 'an earlier refusal'} "
                f"({why}); an operator clears it",
                reason=MediaReason.ORIGIN_REFUSED,
                status_code=held.status or None,
            )

    async def _pace(self, url: str) -> None:
        """Wait out the host's spacing, then stamp it: one request per host at a time (#370).

        Under the host's lock, so two commands never measure the same wait and send
        together. The pacer is re-read until it answers 0, then the holds, then the
        stamp, with no ``await`` between, as ``handler.pace`` does: fetch and capture
        share the pacer.
        """
        host = (urlsplit(url).hostname or "").lower()
        lock = self._pace_locks.get(host)
        if lock is None:
            lock = self._pace_locks[host] = asyncio.Lock()
        async with lock:
            if is_invintus(host) and (last := self._invintus_last.get(host)) is not None:
                wait = INVINTUS_INTERVAL_SECONDS - (self._clock() - last)
                if wait > 0:
                    await self._sleep(wait)
                    self._check_stop()
            waited = 0.0
            while (wait := self._pacer.wait_seconds(url)) > 0:
                if waited + wait > _MAX_PACE_SECONDS:
                    raise _Retryable(f"{host} asks for {wait:.0f} s between requests")
                await self._sleep(wait)
                self._check_stop()
                waited += wait
            # Again, after the waits: another command's refusal may have held the host
            # since ``_send`` looked, and its next request must not go (CR 1).
            self.refuse_if_held(url)
            self._pacer.record(url)
            if is_invintus(host):
                self._invintus_last[host] = self._clock()

    @contextlib.asynccontextmanager
    async def _download_slot(self, url: str) -> AsyncGenerator[None]:
        """One of an Invintus host's ``INVINTUS_DOWNLOADS_PER_HOST``; anything else at once.

        Waited for inside the command's deadline, never outside it: a wait the
        deadline didn't bound could outlast the media reclaim idle, and a sibling
        loop would take a command still running (#370).
        """
        host = (urlsplit(url).hostname or "").lower()
        if not is_invintus(host):
            yield
            return
        slot = self._download_slots.get(host)
        if slot is None:
            slot = self._download_slots[host] = asyncio.Semaphore(INVINTUS_DOWNLOADS_PER_HOST)
        started = self._clock()
        if slot.locked():
            logger.info(
                "waiting for an Invintus host's download slot",
                extra={"host": host, "url": url[:200]},
            )
        async with slot:
            if (waited := self._clock() - started) > 0.5:
                logger.info(
                    "took an Invintus host's download slot",
                    extra={"host": host, "waited_seconds": round(waited, 1)},
                )
            yield

    def _stop_on(self, url: str, status: int) -> None:
        """Hold the host and refuse, if this answer is one that stops Invintus."""
        host = (urlsplit(url).hostname or "").lower()
        stops = (is_invintus(host) and status in _INVINTUS_STOPS) or (
            host == INVINTUS_API_HOST and status == 403
        )
        if not stops:
            return
        self.holds.hold(host, status=status, detail=f"{url[:200]} answered HTTP {status}")
        raise FileFailed(
            f"{url[:200]} answered HTTP {status}: {host} is held until an operator clears it",
            reason=MediaReason.ORIGIN_REFUSED,
            status_code=status,
        )

    def _classify_status(self, url: str, response: httpx.Response) -> None:
        status = response.status_code
        if 200 <= status < 300:
            return
        self._stop_on(url, status)
        if status == 429:
            retry_after = response.headers.get("retry-after", "")
            self._pacer.report_rate_limited(
                url, retry_after_seconds=float(retry_after) if retry_after.isdigit() else None
            )
        if status >= 500 or status in _RETRYABLE:
            raise _Retryable(f"{url[:200]} answered HTTP {status}")
        raise FileFailed(
            f"{url[:200]} answered HTTP {status}",
            reason=MediaReason.HTTP_STATUS,
            status_code=status,
        )

    # Requests.

    async def _send(self, request: httpx.Request) -> httpx.Response:
        """One hop: held hosts refused, paced, guarded. The caller closes the response."""
        url = str(request.url)
        self.refuse_if_held(url)
        await self._pace(url)
        try:
            return await self._client.send(request, stream=True)
        except PermanentFetchError as exc:
            reason = (
                MediaReason.DESTINATION_REFUSED
                if exc.reason == FailureReason.DESTINATION_REFUSED
                else MediaReason.NOT_FETCHABLE
            )
            raise FileFailed(str(exc), reason=reason) from exc
        except (TransientFetchError, httpx.TransportError) as exc:
            raise _Retryable(f"{url[:200]}: {type(exc).__name__}: {exc}") from exc

    async def _open(
        self,
        method: str,
        url: str,
        *,
        first_hop_headers: Mapping[str, str] | None = None,
        every_hop_headers: Mapping[str, str] | None = None,
        **kwargs: object,
    ) -> tuple[str, httpx.Response]:
        """Follow redirects hop by hop; return the final URL and its (streaming) response.

        ``first_hop_headers`` go to ``url``, and on while a redirect stays https on its host.
        ``every_hop_headers`` (a resume's ``Range``, never a credential) go to every hop.
        """
        # Identity: the digest is of the file, and a compressed transfer would only be
        # decoded again on the way to disk.
        base = {
            "user-agent": USER_AGENT,
            "accept-encoding": "identity",
            **(every_hop_headers or {}),
        }
        keyed = {**(first_hop_headers or {}), **base}
        first = urlsplit(url)
        headers = keyed
        for _ in range(_MAX_REDIRECTS + 1):
            request = self._client.build_request(method, url, headers=headers, **kwargs)
            response = await self._send(request)
            if response.is_redirect and "location" in response.headers:
                await response.aclose()
                target = urljoin(url, response.headers["location"])
                if urlsplit(target).scheme not in ("http", "https"):
                    raise FileFailed(
                        f"{url[:200]} redirected to a non-http URL",
                        reason=MediaReason.NOT_FETCHABLE,
                    )
                # As ``requests`` does (CR 20): a 307/308 repeats the method and body,
                # any other redirect is a bodiless GET, and the first hop's headers go
                # on only while the request stays https on the host they were meant for.
                if response.status_code not in (307, 308):
                    method, kwargs = "GET", {}
                hop = urlsplit(target)
                same = first.scheme == hop.scheme == "https" and first.hostname == hop.hostname
                url, headers = target, keyed if same else base
                continue
            return url, response
        raise FileFailed(f"more than {_MAX_REDIRECTS} redirects", reason=MediaReason.NOT_FETCHABLE)

    async def _retrying[T](
        self,
        attempt: Callable[[], Awaitable[T]],
        what: str,
        progress: Callable[[], int] | None = None,
    ) -> T:
        """``attempt`` until it answers, or ``_retry_delays`` run out on failures.

        With ``progress`` (the bytes a download has kept), an attempt that moved it on
        before it broke spends nothing: the next one resumes further along, so only
        attempts that made no progress count. Invintus cut a TVW MP4 every ~2.5 min on
        2026-12-21, which spent a fixed budget on a file that was arriving.
        """
        last: _Retryable | None = None
        stalled = 0
        mark = 0 if progress is None else await asyncio.to_thread(progress)
        while True:
            self._check_stop()
            try:
                return await attempt()
            except _Retryable as exc:
                last = exc
                now = 0 if progress is None else await asyncio.to_thread(progress)
                moved, mark = now > mark, now
                stalled = 0 if moved else stalled + 1
                logger.warning(
                    "a media request failed; retrying",
                    extra={"what": what, "error": str(exc), "kept_bytes": now, "moved": moved},
                )
                if stalled > len(self._retry_delays):
                    break
                await self._sleep(self._retry_delays[max(stalled - 1, 0)])
        raise TransientMediaError(f"{what}: {last}")

    async def download(self, url: str, dest: Path, *, refuse_html: bool = False) -> Downloaded:
        """``url`` to ``dest``, hashed as it streams; ``FileFailed`` or ``TransientMediaError``."""
        # What a stop kept whole opens no connection, so it takes no slot (CR 7). A miss
        # deletes it, which leaves the check inside the slot nothing to hash.
        kept = await asyncio.to_thread(reuse_whole, url, dest)
        if kept is not None:
            return kept
        async with self._download_slot(url):
            return await self._retrying(
                lambda: self._download_once(url, dest, refuse_html),
                url[:200],
                progress=lambda: _kept_bytes(dest),
            )

    async def _download_once(self, url: str, dest: Path, refuse_html: bool) -> Downloaded:
        kept = await asyncio.to_thread(reuse_whole, url, dest)
        if kept is not None:
            return kept
        try:
            return await self._fetch_to(url, dest, refuse_html, await _resumable(url, dest))
        except _Restart as why:
            logger.warning(
                "a media partial could not be continued; fetching it from zero",
                extra={"url": url[:200], "why": str(why)},
            )
            await asyncio.to_thread(drop_partial, dest)
            return await self._fetch_to(url, dest, refuse_html, None)

    async def _fetch_to(
        self, url: str, dest: Path, refuse_html: bool, partial: "_Partial | None"
    ) -> Downloaded:
        headers = None if partial is None else partial.request_headers()
        final, response = await self._open("GET", url, every_hop_headers=headers)
        try:
            if partial is not None:
                partial = partial.continued_by(response)
            self._classify_status(final, response)
            content_type = response.headers.get("content-type")
            if refuse_html and (content_type or "").split(";")[0].strip().lower() in (
                "text/html",
                "application/xhtml+xml",
            ):
                raise FileFailed(
                    f"{final[:200]} is a page, not a media file; no extractor here serves it",
                    reason=MediaReason.UNSUPPORTED_SOURCE,
                )
            remaining = _announced(response)
            offset = 0 if partial is None else partial.kept
            total = (
                partial.total
                if partial is not None
                else (remaining if response.status_code == 200 else None)
            )
            whole = (
                total if total is not None else (None if remaining is None else offset + remaining)
            )
            if whole is not None and whole > self.max_bytes:
                raise _too_large(final, whole, self.max_bytes)
            with self.room(dest.parent, remaining or 0) as claim:
                validator = partial.validator if partial is not None else _validator(response)
                resumable = validator is not None
                await asyncio.to_thread(
                    _write_part_record, dest, url, validator, total if resumable else None
                )
                digest, size = await self._stream_to(
                    response, dest, final, offset=offset, resumable=resumable, claim=claim
                )
        except FileFailed:
            await asyncio.to_thread(drop_partial, dest)
            raise
        finally:
            await response.aclose()
        fetched_at = datetime.now(UTC)
        await asyncio.to_thread(_finish, dest, url, final, digest, size, content_type, fetched_at)
        return Downloaded(
            url=final,
            path=dest,
            sha256=digest,
            size_bytes=size,
            content_type=content_type,
            fetched_at=fetched_at,
        )

    @contextlib.contextmanager
    def room(self, directory: Path, needed: int) -> Generator[Room]:
        """Claim ``needed`` bytes of ``directory``'s filesystem until the block ends (#370).

        Transient unless free space, less the reserve and less what every other claim
        has yet to write, holds ``needed``. Checked and claimed with no ``await``
        between, so two commands can't both take the last of it.

        **A size nobody announced claims nothing** (CR 4): no ``Content-Length``, or a
        YouTube format with no size, is ``needed=0``, as it was before #370. Claiming the
        ceiling instead would refuse at N=1 files that fit today. Such a download is
        bounded only by the media ceiling while it streams.
        """
        free = shutil.disk_usage(directory).free
        owed = sum(claim.remaining for claim in self._claims)
        if free - self._reserve - owed < needed:
            raise TransientMediaError(
                f"scratch has {free} bytes free, {owed} of them claimed by work in flight; "
                f"this needs {needed} plus the {self._reserve}-byte reserve"
            )
        claim = Room(needed)
        self._claims.add(claim)
        try:
            yield claim
        finally:
            self._claims.discard(claim)

    async def _stream_to(
        self,
        response: httpx.Response,
        dest: Path,
        url: str,
        *,
        offset: int,
        resumable: bool,
        claim: Room | None = None,
    ) -> tuple[str, int]:
        """The body onto ``<dest>.part`` from ``offset``; the digest is of the whole file.

        The kept prefix is hashed before anything is appended, never trusted from the
        run that wrote it. A stop's cancellation, or a body that broke off, keeps a
        ``resumable`` partial; any other failure deletes it.
        """
        part = part_of(dest)
        digest = await asyncio.to_thread(_hash_prefix, part, offset)
        size = offset
        try:
            with part.open("ab" if offset else "wb") as out:
                try:
                    async for chunk in response.aiter_bytes(_CHUNK):
                        size += len(chunk)
                        if size > self.max_bytes:
                            raise _too_large(url, size, self.max_bytes, observed=True)
                        digest.update(chunk)
                        await asyncio.to_thread(out.write, chunk)
                        if claim is not None:
                            claim.wrote(size - offset)
                except httpx.TransportError as exc:
                    raise _Retryable(f"{url[:200]}: the body broke off: {exc}") from exc
        except (_Retryable, asyncio.CancelledError):
            if not resumable:
                await asyncio.to_thread(drop_partial, dest)
            raise
        except BaseException:
            await asyncio.to_thread(drop_partial, dest)
            raise
        return digest.hexdigest(), size

    async def _invintus_api(self, url: str, body: Mapping[str, object], what: str) -> object:
        """One Invintus API answer as JSON: getDetailed's, or a Search/general page's (#395).

        Retried in-handler as any media request is (408, 5xx). A refusal that holds the
        API host (403, 429, 503) or an answer that is not JSON closes the command:
        ``PermanentMediaError``.
        """

        async def attempt() -> object:
            final, response = await self._open(
                "POST", url, first_hop_headers=_INVINTUS_HEADERS, json=body
            )
            try:
                self._classify_status(final, response)
                raw = await response.aread()
            finally:
                await response.aclose()
            try:
                return json.loads(raw)
            except ValueError as exc:
                raise FileFailed(
                    f"{what} answered something that is not JSON",
                    reason=MediaReason.EXTRACTOR_FAILED,
                ) from exc

        try:
            return await self._retrying(attempt, what)
        except FileFailed as exc:
            raise PermanentMediaError(
                str(exc), reason=exc.reason, status_code=exc.status_code
            ) from exc

    async def resolve_invintus(self, source: Invintus) -> InvintusMedia:
        """``getDetailed`` for the event; its ``videoThumbnail`` hash names both downloads.

        The request is Gate B's (CannObserv/cli ``scripts/gate_b.py``, CR 15): the public
        embedder headers, ``eventID`` as a string, the detail under ``data`` or at the
        top. An event that is not ``published`` has no archive yet. A named
        ``audioDownload`` is preferred to the hash-derived MP3, as Gate B does. A
        different shape fails ``extractor_failed``, and a 403 holds the API host.

        **Neither one named** (#395, a 2023 event): the hash is looked for on the
        event's ``Search/general`` row (``_search_hash``). Only the hash is taken from
        it; both URLs are built on ``m-download``, as for a thumbnail's.
        """
        body = {"clientID": source.client_id, "eventID": source.event_id, "showStreams": True}
        answer = await self._invintus_api(
            INVINTUS_API_URL, body, f"the Invintus lookup (getDetailed) for event {source.event_id}"
        )
        detail = answer.get("data") if isinstance(answer, dict) else None
        if not isinstance(detail, dict):
            detail = answer if isinstance(answer, dict) else {}
        status = detail.get("eventStatus")
        if status != "published":
            raise PermanentMediaError(
                f"Invintus event {source.event_id} is {str(status)[:40]!r}, not published",
                reason=MediaReason.EXTRACTOR_FAILED,
            )
        media_hash = hash_of_thumbnail(detail.get("videoThumbnail"))
        audio_url = _invintus_https(detail.get("audioDownload"))
        if media_hash is None and audio_url is None:
            media_hash = await self._search_hash(source, detail.get("startDateTime"))
        root = (
            None
            if media_hash is None
            else f"{INVINTUS_DOWNLOAD_ROOT}/{source.client_id}/{media_hash}"
        )
        if audio_url is None and root is not None:
            audio_url = f"{root}_audio.mp3"
        if audio_url is None:  # pragma: no cover - _search_hash names a hash or raises
            raise PermanentMediaError(
                f"the Invintus lookup for event {source.event_id} names no download",
                reason=MediaReason.EXTRACTOR_FAILED,
            )
        return InvintusMedia(video_url=None if root is None else f"{root}.mp4", audio_url=audio_url)

    async def _search_hash(self, source: Invintus, start: object) -> str:
        """The event's hash from its ``Search/general`` row, on its own day (#395).

        Pacific day, as ``startDateTime`` gives it, for both bounds; matched on
        ``eventID`` and ``clientID``. The hash is the row's ``videoDownload`` leaf
        (``<hash>.mp4``), else its ``audioDownload`` leaf (``<hash>_audio.mp3``).
        Paged by ``meta.count``, never ``totalPages`` (0 beside ``count: 11`` live) and
        never until an empty page (a page past the last clamps to page 1, per Observo),
        at most ``INVINTUS_SEARCH_MAX_PAGES``. Nothing found fails ``extractor_failed``.
        """
        missing = (
            f"the Invintus lookup (getDetailed) for event {source.event_id} names no "
            "audioDownload and no videoThumbnail hash"
        )
        day = _event_day(start)
        if day is None:
            raise PermanentMediaError(
                f"{missing}, and no startDateTime ({str(start)[:40]!r}) to search its day by",
                reason=MediaReason.EXTRACTOR_FAILED,
            )
        what = f"Search/general for {day}"
        page = 1
        while True:
            answer = await self._invintus_api(
                INVINTUS_SEARCH_URL,
                {
                    "clientID": source.client_id,
                    "terms": "*",
                    "startDateTime": f"{day} 00:00:00",
                    "stopDateTime": f"{day} 23:59:59",
                    "resultMax": INVINTUS_SEARCH_PAGE_SIZE,
                    "resultPage": page,
                },
                f"{what}, page {page}, for event {source.event_id}",
            )
            row = _event_row(answer, source)
            if row is not None:
                found = hash_of_download(row.get("videoDownload"), ".mp4") or (
                    hash_of_download(row.get("audioDownload"), "_audio.mp3")
                )
                if found is None:
                    raise PermanentMediaError(
                        f"{missing}, and its {what} row names no download hash",
                        reason=MediaReason.EXTRACTOR_FAILED,
                    )
                logger.info(
                    "found an Invintus hash on the event's Search/general row",
                    extra={"event_id": source.event_id, "day": day, "page": page},
                )
                return found
            meta = answer.get("meta") if isinstance(answer, dict) else None
            count = meta.get("count") if isinstance(meta, dict) else None
            pages = (
                -(-count // INVINTUS_SEARCH_PAGE_SIZE)
                if isinstance(count, int) and not isinstance(count, bool)
                else 1
            )
            if page >= min(pages, INVINTUS_SEARCH_MAX_PAGES):
                raise PermanentMediaError(
                    f"{missing}, and {what} has no row for it "
                    f"({count if isinstance(count, int) else '?'} rows, {page} page(s) read)",
                    reason=MediaReason.EXTRACTOR_FAILED,
                )
            page += 1


# Scratch files (#371): where a download's partial, its record and a whole file's record live.


def part_of(dest: Path) -> Path:
    """Where ``dest`` grows until it is whole."""
    return dest.with_name(f"{dest.name}.part")


def part_record_of(dest: Path) -> Path:
    """What a partial was fetched as: its URL, its validator and the whole file's size."""
    return dest.with_name(f"{dest.name}.part.json")


def record_of(dest: Path) -> Path:
    """What a whole file is: its URL, digest, size, type and when its last byte arrived."""
    return dest.with_name(f"{dest.name}.json")


def write_json(path: Path, record: Mapping[str, object]) -> None:
    """``record`` at ``path``, whole or not at all."""
    tmp = path.with_name(f".{path.name}.tmp")
    tmp.write_text(json.dumps(record), encoding="utf-8")
    os.replace(tmp, path)


def read_json(path: Path) -> dict | None:
    """The record at ``path``, or ``None`` for one missing or unreadable."""
    try:
        record = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None
    return record if isinstance(record, dict) else None


def _kept_bytes(dest: Path) -> int:
    """What a download of ``dest`` has kept so far: its partial's size, or nothing."""
    try:
        return part_of(dest).stat().st_size
    except FileNotFoundError:
        return 0


def drop_partial(dest: Path) -> None:
    """Forget ``dest``'s partial and its record."""
    for path in (part_of(dest), part_record_of(dest)):
        path.unlink(missing_ok=True)


def drop_whole(dest: Path) -> None:
    """Forget a whole file and its record."""
    for path in (dest, record_of(dest)):
        path.unlink(missing_ok=True)


def hash_file(path: Path) -> tuple[str, int]:
    """sha256 and size of ``path``, read in chunks."""
    digest = hashlib.sha256()
    size = 0
    with path.open("rb") as f:
        while chunk := f.read(_CHUNK):
            digest.update(chunk)
            size += len(chunk)
    return digest.hexdigest(), size


def _hash_prefix(part: Path, offset: int) -> "hashlib._Hash":
    """A sha256 already fed the first ``offset`` bytes of ``part``, which is cut there."""
    digest = hashlib.sha256()
    if not offset:
        return digest
    with part.open("r+b") as f:
        f.truncate(offset)
        remaining = offset
        while remaining and (chunk := f.read(min(_CHUNK, remaining))):
            digest.update(chunk)
            remaining -= len(chunk)
    return digest


def reuse_whole(url: str, dest: Path, **identity: object) -> Downloaded | None:
    """A whole file an earlier delivery finished, re-hashed; ``None`` to fetch it.

    Reused only when its record names ``url`` (and every ``identity`` field) and its
    bytes still hash to the recorded digest. Anything else is deleted.
    """
    record = read_json(record_of(dest))
    if record is None or not dest.is_file():
        drop_whole(dest)
        return None
    if record.get("url") != url or any(record.get(k) != v for k, v in identity.items()):
        drop_whole(dest)
        return None
    digest, size = hash_file(dest)
    if digest != record.get("sha256") or size != record.get("size_bytes"):
        logger.warning(
            "a finished media file no longer matches its record; fetching it again",
            extra={"url": url[:200], "path": str(dest)},
        )
        drop_whole(dest)
        return None
    try:
        fetched_at = datetime.fromisoformat(str(record["fetched_at"]))
    except (KeyError, ValueError):
        drop_whole(dest)
        return None
    return Downloaded(
        url=str(record.get("final_url") or url),
        path=dest,
        sha256=digest,
        size_bytes=size,
        content_type=record.get("content_type"),
        fetched_at=fetched_at,
    )


def finish_whole(dest: Path, record: Mapping[str, object]) -> None:
    """``<dest>.part`` becomes ``dest``, recorded."""
    os.replace(part_of(dest), dest)
    record_whole(dest, record)


def record_whole(dest: Path, record: Mapping[str, object]) -> None:
    """``dest`` is whole: record it, and forget its partial's record."""
    write_json(record_of(dest), record)
    part_record_of(dest).unlink(missing_ok=True)


def _finish(
    dest: Path,
    url: str,
    final: str,
    digest: str,
    size: int,
    content_type: str | None,
    fetched_at: datetime,
) -> None:
    finish_whole(
        dest,
        {
            "url": url,
            "final_url": final,
            "sha256": digest,
            "size_bytes": size,
            "content_type": content_type,
            "fetched_at": fetched_at.isoformat(),
        },
    )


def _write_part_record(
    dest: Path, url: str, validator: Mapping[str, str] | None, total: int | None
) -> None:
    if validator is None:
        part_record_of(dest).unlink(missing_ok=True)
        return
    write_json(part_record_of(dest), {"url": url, "validator": dict(validator), "total": total})


def _validator(response: httpx.Response) -> dict[str, str] | None:
    """A strong ``ETag``, else ``Last-Modified``: what a resume must find unchanged."""
    etag = response.headers.get("etag")
    if etag and not etag.startswith("W/"):
        return {"etag": etag}
    modified = response.headers.get("last-modified")
    return {"last_modified": modified} if modified else None


_CONTENT_RANGE = re.compile(r"bytes (\d+)-(\d+)/(\d+|\*)\Z")


@dataclass(frozen=True, slots=True)
class _Partial:
    """A kept partial an origin may continue."""

    kept: int
    validator: Mapping[str, str]
    total: int | None

    def request_headers(self) -> dict[str, str]:
        value = self.validator.get("etag") or self.validator.get("last_modified") or ""
        return {"range": f"bytes={self.kept}-", "if-range": value}

    def continued_by(self, response: httpx.Response) -> "_Partial | None":
        """This partial, if ``response`` continues it; ``None`` if it is a fresh 200.

        ``_Restart`` for a 416, or a 206 at another offset, of another total, or under
        another validator. Any other status is the caller's to classify.
        """
        status = response.status_code
        if status == 200:
            return None
        if status == 416:
            raise _Restart("the origin answered 416 to the kept range")
        if status != 206:
            return self
        match = _CONTENT_RANGE.match(response.headers.get("content-range", ""))
        if match is None or int(match.group(1)) != self.kept:
            raise _Restart("a 206 that does not start at the kept size")
        total = None if match.group(3) == "*" else int(match.group(3))
        if self.total is not None and total != self.total:
            raise _Restart(f"a 206 of {total} bytes, not the recorded {self.total}")
        if _validator(response) != dict(self.validator):
            raise _Restart("a 206 under another validator")
        return _Partial(kept=self.kept, validator=self.validator, total=total or self.total)


async def _resumable(url: str, dest: Path) -> _Partial | None:
    """The kept partial for ``url``, or ``None`` (and nothing kept) when there is none to use."""

    def look() -> _Partial | None:
        part = part_of(dest)
        record = read_json(part_record_of(dest))
        size = part.stat().st_size if part.is_file() else 0
        validator = None if record is None else record.get("validator")
        total = None if record is None else record.get("total")
        if (
            size < 1
            or record is None
            or record.get("url") != url
            or not isinstance(validator, dict)
            or not (validator.get("etag") or validator.get("last_modified"))
            or not (total is None or (isinstance(total, int) and size < total))
        ):
            drop_partial(dest)
            return None
        return _Partial(kept=size, validator=validator, total=total)

    return await asyncio.to_thread(look)


def _announced(response: httpx.Response) -> int | None:
    value = response.headers.get("content-length", "")
    return int(value) if value.isdigit() else None


def _too_large(url: str, size: int, maximum: int, *, observed: bool = False) -> FileFailed:
    verb = "passed" if observed else "announces"
    return FileFailed(
        f"{url[:200]} {verb} {size} bytes, over the {maximum}-byte media ceiling",
        reason=MediaReason.MEDIA_TOO_LARGE,
    )
