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

**Invintus is the operator's politeness** (archiver#410 §7):

- at most one request a second to each Invintus host, whatever the fetch policy says;
- every media request identifies as ``co-replicator/1.0``;
- the **first** 429 or 503 from any Invintus host, or 403 from its API, *holds* that
  host: a file under ``REPLICATOR_MEDIA_HOLDS_DIR`` an operator removes to clear it.
  The request is not retried, and it answers ``origin_refused``. A held host is
  refused before any request, so the next command stops too.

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
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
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
INVINTUS_DOWNLOAD_ROOT = "https://m-download.invintus.com"
# Invintus's public embedder credentials, as its web player sends them and as Gate B
# and Observo do (CannObserv/cli scripts/gate_b.py; observo docs/providers/tvw.md).
# Public, so a constant; sent to the API host only, never across a redirect (CR 15).
INVINTUS_EMBEDDER_KEY = "7WhiEBzijpritypp8bqcU7pfU9uicDR"
_INVINTUS_HEADERS = {"authorization": "embedder", "wsc-api-key": INVINTUS_EMBEDDER_KEY}
# Seconds between two requests to one Invintus host.
INVINTUS_INTERVAL_SECONDS = 1.0
# The statuses that stop Invintus, and hold the host they came from.
_INVINTUS_STOPS = frozenset({429, 503})
_RETRYABLE = frozenset({408, 429})
_MAX_REDIRECTS = 10
_CHUNK = 1024 * 1024
# A politeness wait longer than this is left to the next attempt, not slept through.
_MAX_PACE_SECONDS = 300.0
_PACE_ROUNDS = 3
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


class MediaFetcher:
    """Downloads and lookups for one worker, sharing fetch's ``HostPacer``."""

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
            raise FileFailed(
                f"{host} is held since {held.held_at or 'an earlier refusal'} "
                f"(HTTP {held.status or '?'}); an operator clears it",
                reason=MediaReason.ORIGIN_REFUSED,
                status_code=held.status or None,
            )

    async def _pace(self, url: str) -> None:
        host = (urlsplit(url).hostname or "").lower()
        if is_invintus(host) and (last := self._invintus_last.get(host)) is not None:
            wait = INVINTUS_INTERVAL_SECONDS - (self._clock() - last)
            if wait > 0:
                await self._sleep(wait)
                self._check_stop()
        for _ in range(_PACE_ROUNDS):
            wait = self._pacer.wait_seconds(url)
            if wait <= 0:
                break
            if wait > _MAX_PACE_SECONDS:
                raise _Retryable(f"{host} asks for {wait:.0f} s between requests")
            await self._sleep(wait)
            self._check_stop()
        self._pacer.record(url)
        if is_invintus(host):
            self._invintus_last[host] = self._clock()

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
        **kwargs: object,
    ) -> tuple[str, httpx.Response]:
        """Follow redirects hop by hop; return the final URL and its (streaming) response.

        ``first_hop_headers`` go to ``url``, and on while a redirect stays https on its host.
        """
        # Identity: the digest is of the file, and a compressed transfer would only be
        # decoded again on the way to disk.
        base = {"user-agent": USER_AGENT, "accept-encoding": "identity"}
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

    async def _retrying[T](self, attempt: Callable[[], Awaitable[T]], what: str) -> T:
        last: _Retryable | None = None
        for delay in (*self._retry_delays, None):
            self._check_stop()
            try:
                return await attempt()
            except _Retryable as exc:
                last = exc
                logger.warning(
                    "a media request failed; retrying", extra={"what": what, "error": str(exc)}
                )
                if delay is None:
                    break
                await self._sleep(delay)
        raise TransientMediaError(f"{what}: {last}")

    async def download(self, url: str, dest: Path, *, refuse_html: bool = False) -> Downloaded:
        """``url`` to ``dest``, hashed as it streams; ``FileFailed`` or ``TransientMediaError``."""
        return await self._retrying(lambda: self._download_once(url, dest, refuse_html), url[:200])

    async def _download_once(self, url: str, dest: Path, refuse_html: bool) -> Downloaded:
        final, response = await self._open("GET", url)
        try:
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
            announced = _announced(response)
            if announced is not None and announced > self.max_bytes:
                raise _too_large(final, announced, self.max_bytes)
            self.ensure_room(dest.parent, announced or 0)
            digest, size = await self._stream_to(response, dest, final)
        finally:
            await response.aclose()
        return Downloaded(
            url=final,
            path=dest,
            sha256=digest,
            size_bytes=size,
            content_type=content_type,
            fetched_at=datetime.now(UTC),
        )

    def ensure_room(self, directory: Path, needed: int) -> None:
        """Transient unless ``directory``'s filesystem holds ``needed`` plus the reserve."""
        free = shutil.disk_usage(directory).free
        if free - self._reserve < needed:
            raise TransientMediaError(
                f"scratch has {free} bytes free; this file needs {needed} plus the "
                f"{self._reserve}-byte reserve"
            )

    async def _stream_to(self, response: httpx.Response, dest: Path, url: str) -> tuple[str, int]:
        digest = hashlib.sha256()
        size = 0
        try:
            with dest.open("wb") as out:
                try:
                    async for chunk in response.aiter_bytes(_CHUNK):
                        size += len(chunk)
                        if size > self.max_bytes:
                            raise _too_large(url, size, self.max_bytes, observed=True)
                        digest.update(chunk)
                        await asyncio.to_thread(out.write, chunk)
                except httpx.TransportError as exc:
                    raise _Retryable(f"{url[:200]}: the body broke off: {exc}") from exc
        except BaseException:
            await asyncio.to_thread(dest.unlink, missing_ok=True)
            raise
        return digest.hexdigest(), size

    async def resolve_invintus(self, source: Invintus) -> InvintusMedia:
        """``getDetailed`` for the event; its ``videoThumbnail`` hash names both downloads.

        The request is Gate B's (CannObserv/cli ``scripts/gate_b.py``, CR 15): the public
        embedder headers, ``eventID`` as a string, the detail under ``data`` or at the
        top. An event that is not ``published`` has no archive yet. A named
        ``audioDownload`` is preferred to the hash-derived MP3, as Gate B does. A
        different shape fails ``extractor_failed``, and a 403 holds the API host.
        """
        body = {"clientID": source.client_id, "eventID": source.event_id, "showStreams": True}

        async def attempt() -> object:
            final, response = await self._open(
                "POST", INVINTUS_API_URL, first_hop_headers=_INVINTUS_HEADERS, json=body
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
                    "the Invintus lookup answered something that is not JSON",
                    reason=MediaReason.EXTRACTOR_FAILED,
                ) from exc

        try:
            answer = await self._retrying(attempt, f"Invintus event {source.event_id}")
        except FileFailed as exc:
            raise PermanentMediaError(
                str(exc), reason=exc.reason, status_code=exc.status_code
            ) from exc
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
        root = (
            None
            if media_hash is None
            else f"{INVINTUS_DOWNLOAD_ROOT}/{source.client_id}/{media_hash}"
        )
        audio_url = _invintus_https(detail.get("audioDownload"))
        if audio_url is None and root is not None:
            audio_url = f"{root}_audio.mp3"
        if audio_url is None:
            raise PermanentMediaError(
                f"the Invintus lookup for event {source.event_id} names no audioDownload "
                "and no videoThumbnail hash",
                reason=MediaReason.EXTRACTOR_FAILED,
            )
        return InvintusMedia(video_url=None if root is None else f"{root}.mp4", audio_url=audio_url)


def _announced(response: httpx.Response) -> int | None:
    value = response.headers.get("content-length", "")
    return int(value) if value.isdigit() else None


def _too_large(url: str, size: int, maximum: int, *, observed: bool = False) -> FileFailed:
    verb = "passed" if observed else "announces"
    return FileFailed(
        f"{url[:200]} {verb} {size} bytes, over the {maximum}-byte media ceiling",
        reason=MediaReason.MEDIA_TOO_LARGE,
    )
