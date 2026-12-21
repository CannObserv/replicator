"""Where media outputs go (#362): the destination, chunk by chunk, and the seed index.

**A destination write is create-if-absent and interruptible.** co-core's
``create_if_absent`` uploads a file in one thread call, which a stop can't cancel,
and a multi-GB upload would overrun ``TimeoutStopSec``. So :class:`ChunkedWriter`
opens a resumable session under ``ifGenerationMatch=0``, sends one chunk per
thread call (each bounded by ``REPLICATOR_BLOB_TIMEOUT_SECONDS``), and checks the
stop between chunks. An abandoned session finalizes nothing, so no partial object
is ever visible.

**A session outlives a stop** (#371). With a ``session_file``, the session URI is
kept beside the file, mode 0600, with the key, md5 and size it was opened for. The
next delivery asks GCS where it stands (``bytes */<size>``) and sends only the rest;
a session for other bytes, or one GCS has lost (404/410), is replaced by a new one.
The URI authorizes the upload without further auth, so it is deleted once the
object is final or the output fails, and never logged: a request error's text is
redacted before it reaches the journal. The session's md5 binds it to these bytes.

**The key is content-addressed** (``<stem>-<sha256>.<ext>``), so an object already
there with the same md5 is this output: a redelivery or a refresh writes nothing.
Different bytes at that key is ``write_conflict``, which takes a hash collision or
a hand edit.

**The seed index** (archiver#410 §8) maps a fetched audio source's (``sha256``,
size) to a Gate B analysis copy that ``scripts/import_gate_b.py`` already
verified. Adoption re-checks the cached object's md5 against the index, then copies
it server-side into the permanent store at ``uri_for(analysis sha256)``. If any
check fails, the copy is encoded instead.
"""

import asyncio
import base64
import contextlib
import hashlib
import json
import os
import re
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Protocol

from co_core.effects.gcs import GcsCopyIfAbsent, GcsCreateOutcome, GcsCreateResult
from co_core.pure.util.blobstore import FINGERPRINT_RE, METADATA_CONTENT_SHA256

from src.core.errors import MediaReason, TransientMediaError
from src.core.logging import get_logger
from src.worker.media_fetch import FileFailed
from src.worker.media_tools import ANALYSIS_MEDIA_TYPE
from src.worker.replicate import GCS_OPTIONS

logger = get_logger(__name__)

SEED_RECIPE = "analysis-audio/1"
_READ_CHUNK = 1024 * 1024
DEFAULT_RETRY_DELAYS = (5.0, 30.0)
# One rewrite call's bound, above REPLICATOR_BLOB_TIMEOUT_SECONDS: on the #388 rehearsal
# (12 GiB, COLDLINE to STANDARD) GCS answered every call at ~27.9 s, so 30 s would time
# out on jitter alone. Also the worst a stop waits for the call in flight.
REWRITE_CALL_TIMEOUT_SECONDS = 60.0


@dataclass(frozen=True, slots=True)
class Digests:
    """A file's identity, both ways a store reads it."""

    sha256: str
    md5_b64: str
    size: int


def _digests(path: Path) -> Digests:
    sha, md5, size = hashlib.sha256(), hashlib.md5(usedforsecurity=False), 0
    with path.open("rb") as f:
        while chunk := f.read(_READ_CHUNK):
            sha.update(chunk)
            md5.update(chunk)
            size += len(chunk)
    return Digests(sha.hexdigest(), base64.b64encode(md5.digest()).decode("ascii"), size)


async def file_digests(path: Path) -> Digests:
    """sha256, GCS's base64 md5 and the size, read once, off the event loop."""
    return await asyncio.to_thread(_digests, path)


@dataclass(frozen=True, slots=True)
class Written:
    """Where an output now is. ``created`` is False when identical bytes were already there."""

    uri: str
    public_url: str
    created: bool


type Put = Callable[..., Any]


def _requests_put(
    url: str, *, headers: Mapping[str, str], data: bytes | None, timeout: float
) -> Any:
    import requests  # noqa: PLC0415 — the sync stack's, only on the write path

    return requests.put(url, headers=dict(headers), data=data, timeout=timeout)


class ChunkedWriter:
    """Create-if-absent from a local file into one bucket, a chunk per request."""

    def __init__(
        self,
        bucket: Any,
        *,
        chunk_bytes: int,
        timeout_seconds: float,
        stop: asyncio.Event,
        put: Put = _requests_put,
        retry_delays: tuple[float, ...] = DEFAULT_RETRY_DELAYS,
    ) -> None:
        self._bucket = bucket
        self._chunk = chunk_bytes
        self._timeout = timeout_seconds
        self._stop = stop
        self._put = put
        self._retry_delays = retry_delays

    async def write_if_absent(
        self,
        name: str,
        path: Path,
        *,
        content_type: str,
        digests: Digests,
        session_file: Path | None = None,
        options: Mapping[str, str | None] | None = None,
    ) -> Written:
        """``path`` at ``name``, unless the same bytes are already there.

        ``session_file`` keeps the resumable session across a stop (#371). ``options``
        are the destination's, as ``gcs_object_options`` reads them: each one set rides
        the session, so the object is created with it (#362).
        """
        uri = f"gs://{self._bucket.name}/{name}"
        existing = await self._existing(name)
        if existing is not None:
            await _forget(session_file)
            return self._already(name, uri, existing, digests)
        try:
            finished = await self._upload(
                name, path, content_type, digests, uri, session_file, options or {}
            )
        except BaseException as exc:
            # A stop keeps the session for the next delivery; anything else ends it.
            if not (self._stop.is_set() or isinstance(exc, asyncio.CancelledError)):
                await _forget(session_file)
            raise
        await _forget(session_file)
        if finished == 412:
            # Someone wrote it between the read and the session: decide as if it was there.
            existing = await self._existing(name)
            if existing is None:
                raise TransientMediaError(f"{uri}: 412 with no object to compare")
            return self._already(name, uri, existing, digests)
        return Written(uri=uri, public_url=self._bucket.blob(name).public_url, created=True)

    async def copy_if_absent(
        self,
        name: str,
        *,
        source_bucket: str,
        source_name: str,
        content_type: str,
        digests: Digests,
        options: Mapping[str, str | None] | None = None,
    ) -> Written:
        """A server-side copy of ``source`` to ``name``, unless the same bytes are there (#388).

        co-core's ``copy_if_absent`` runs the whole rewrite-token loop in one thread
        call, which a stop can't interrupt (decision 4). Here each ``Blob.rewrite`` is
        its own thread call and one request (the client's retry off), bounded by
        ``REWRITE_CALL_TIMEOUT_SECONDS`` or the blob timeout if longer, and the stop is
        checked between them. A hiccup re-sends the same token on ``retry_delays``. A
        stop abandons the copy: nothing is visible until the rewrite completes, and the
        next delivery starts it again.

        The destination's type, the ``co-content-sha256`` stamp and its options are set
        before the first call, so the body is never empty and the source's own metadata
        never rides across. A 412 is decided by md5 as the upload's is. A 404 with our
        own source gone takes an operator delete, so it retries; with the source there,
        the destination is what's missing, and it closes the output as the upload's
        session 404 does.
        """
        uri = f"gs://{self._bucket.name}/{name}"
        existing = await self._existing(name)
        if existing is not None:
            return self._already(name, uri, existing, digests)
        source = self._bucket.client.bucket(source_bucket).blob(source_name)
        blob = self._bucket.blob(name)
        blob.content_type = content_type
        blob.metadata = {METADATA_CONTENT_SHA256: digests.sha256}
        for option in GCS_OPTIONS:
            if (value := (options or {}).get(option)) is not None:
                setattr(blob, option, value)
        token: str | None = None
        failures = 0
        timeout = max(self._timeout, REWRITE_CALL_TIMEOUT_SECONDS)
        while True:
            if self._stop.is_set():
                raise TransientMediaError(f"{uri}: the worker is stopping; the copy is abandoned")
            try:
                # retry=None: the client's own retry would hold one thread call up to 120 s.
                token, _, _ = await asyncio.to_thread(
                    blob.rewrite,
                    source,
                    token=token,
                    if_generation_match=0,
                    timeout=timeout,
                    retry=None,
                )
            except Exception as exc:
                status = getattr(exc, "code", None)
                if status == 412:
                    existing = await self._existing(name)
                    if existing is None:
                        raise TransientMediaError(f"{uri}: 412 with no object to compare") from exc
                    return self._already(name, uri, existing, digests)
                if status == 404 and await self._source_there(source) is not True:
                    raise TransientMediaError(
                        f"{uri}: the copy's source gs://{source_bucket}/{source_name} is "
                        f"missing or unreadable (404)"
                    ) from exc
                classified = _classify(exc, uri)
                if isinstance(classified, FileFailed):
                    raise classified from exc
                failures += 1
                if failures > len(self._retry_delays):
                    raise TransientMediaError(
                        f"{uri}: the copy kept failing (last: {classified})"
                    ) from exc
                # The same token again: what GCS already copied is kept.
                await asyncio.sleep(self._retry_delays[failures - 1])
                continue
            failures = 0
            if token is None:
                break
        if blob.md5_hash is not None and blob.md5_hash != digests.md5_b64:
            raise TransientMediaError(
                f"{uri}: GCS copied md5 {blob.md5_hash}, the file's is {digests.md5_b64}"
            )
        return Written(uri=uri, public_url=blob.public_url, created=True)

    async def _source_there(self, source: Any) -> bool | None:
        """Whether a 404's source exists: if it does, the destination is what's missing.

        ``None`` when the check itself fails, which the caller reads as transient.
        """
        try:
            return await asyncio.to_thread(source.exists, timeout=self._timeout, retry=None)
        except Exception:
            return None

    async def _upload(
        self,
        name: str,
        path: Path,
        content_type: str,
        digests: Digests,
        uri: str,
        session_file: Path | None,
        options: Mapping[str, str | None],
    ) -> int:
        """The final status: 200/201 written, 412 already there."""
        kept = await asyncio.to_thread(_load_session, session_file, name, digests)
        if kept is not None:
            query = await self._request(kept, {"Content-Range": f"bytes */{digests.size}"}, None)
            status = getattr(query, "status_code", None)
            if status in (200, 201):
                self._check_md5(query, digests, uri)
                return status
            if status == 308:
                return await self._send(kept, path, digests, uri, offset=_resume_at(query))
            logger.info(
                "a kept media upload session is gone; opening a new one",
                extra={"uri": uri, "status": status},
            )
        blob = self._bucket.blob(name)
        blob.metadata = {METADATA_CONTENT_SHA256: digests.sha256}
        # In the session's metadata, so GCS refuses to finalize other bytes (CR 6): a
        # check after the object exists would leave them at the content address.
        blob.md5_hash = digests.md5_b64
        # The RepSpec's class and headers, on the create itself, as replicate's are: a
        # 400 for a bad value closes the output ``invalid_destination`` below (#362).
        # Only the named three, whatever the mapping holds (CR 2).
        for option in GCS_OPTIONS:
            if (value := options.get(option)) is not None:
                setattr(blob, option, value)
        try:
            session = await asyncio.to_thread(
                blob.create_resumable_upload_session,
                content_type=content_type,
                size=digests.size,
                timeout=self._timeout,
                if_generation_match=0,
            )
        except Exception as exc:
            if getattr(exc, "code", None) != 412:
                raise _classify(exc, uri) from exc
            # GCS checks ifGenerationMatch=0 when the session opens too (CR 5).
            return 412
        if session_file is not None:
            await asyncio.to_thread(_save_session, session_file, name, digests, session)
        return await self._send(session, path, digests, uri)

    async def _existing(self, name: str) -> Any:
        try:
            return await asyncio.to_thread(self._bucket.get_blob, name, timeout=self._timeout)
        except Exception as exc:
            raise _classify(exc, f"gs://{self._bucket.name}/{name}") from exc

    def _already(self, name: str, uri: str, existing: Any, digests: Digests) -> Written:
        if existing.md5_hash != digests.md5_b64:
            raise FileFailed(
                f"{uri} already holds different bytes (md5 {existing.md5_hash}, ours "
                f"{digests.md5_b64}); a content-addressed key should never",
                reason=MediaReason.WRITE_CONFLICT,
            )
        return Written(uri=uri, public_url=self._bucket.blob(name).public_url, created=False)

    async def _send(
        self, session: str, path: Path, digests: Digests, uri: str, *, offset: int = 0
    ) -> int:
        """Every chunk from ``offset``; the final status (200/201 written, 412 already there)."""
        failures = 0
        with path.open("rb") as f:
            while True:
                if self._stop.is_set():
                    raise TransientMediaError(
                        f"{uri}: the worker is stopping; the upload is abandoned"
                    )
                f.seek(offset)
                chunk = await asyncio.to_thread(f.read, self._chunk)
                end = offset + len(chunk) - 1
                headers = {"Content-Range": f"bytes {offset}-{end}/{digests.size}"}
                response = await self._request(session, headers, chunk)
                status = getattr(response, "status_code", None)
                if status in (200, 201):
                    self._check_md5(response, digests, uri)
                    return status
                if status == 412:
                    return 412
                if status in (404, 410):
                    # The session expired or was lost: restartable, never a refusal (CR 7).
                    raise TransientMediaError(
                        f"{uri}: the upload session is gone ({status}); the next try starts one"
                    )
                if status == 400 and end == digests.size - 1:
                    # The finalize refused: the bytes received miss the session's md5.
                    raise TransientMediaError(
                        f"{uri}: GCS refused to finalize (400): the bytes it received do not "
                        f"match the file's md5 {digests.md5_b64}"
                    )
                if status == 308:
                    offset, failures = _resume_at(response), 0
                    continue
                if status is not None and 400 <= status < 500 and status not in (408, 429):
                    raise _classify_status(status, uri)
                failures += 1
                if failures > len(self._retry_delays):
                    raise TransientMediaError(f"{uri}: the upload kept failing (last: {status})")
                await asyncio.sleep(self._retry_delays[failures - 1])
                query = await self._request(
                    session, {"Content-Range": f"bytes */{digests.size}"}, None
                )
                query_status = getattr(query, "status_code", None)
                if query_status in (200, 201):
                    self._check_md5(query, digests, uri)
                    return query_status
                offset = _resume_at(query) if query_status == 308 else offset

    async def _request(self, session: str, headers: dict[str, str], data: bytes | None) -> Any:
        try:
            return await asyncio.to_thread(
                self._put, session, headers=headers, data=data, timeout=self._timeout
            )
        except Exception as exc:
            # Redacted: a requests error's text carries the session URI (#371).
            logger.warning(
                "a media upload request failed",
                extra={"error": redact_session(f"{type(exc).__name__}: {exc}")},
            )
            return None

    @staticmethod
    def _check_md5(response: Any, digests: Digests, uri: str) -> None:
        try:
            remote = response.json().get("md5Hash")
        except (ValueError, AttributeError):
            remote = None
        if remote is not None and remote != digests.md5_b64:
            raise TransientMediaError(
                f"{uri}: GCS stored md5 {remote}, the file's is {digests.md5_b64}"
            )


_UPLOAD_ID = re.compile(r"(upload_id=)[^&\s'\"]+")


def redact_session(text: str) -> str:
    """``text`` with any resumable session's ``upload_id`` removed."""
    return _UPLOAD_ID.sub(r"\1<redacted>", text)


def _load_session(session_file: Path | None, name: str, digests: Digests) -> str | None:
    """The kept session for exactly this key and these bytes, else ``None`` (and none kept)."""
    if session_file is None:
        return None
    try:
        record = json.loads(session_file.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        record = None
    if (
        isinstance(record, dict)
        and record.get("name") == name
        and record.get("md5") == digests.md5_b64
        and record.get("size") == digests.size
        and isinstance(record.get("session"), str)
    ):
        return record["session"]
    session_file.unlink(missing_ok=True)
    return None


def _save_session(session_file: Path, name: str, digests: Digests, session: str) -> None:
    """The session at ``session_file``, created 0600: it is a credential."""
    tmp = session_file.with_name(f".{session_file.name}.tmp")
    tmp.unlink(missing_ok=True)
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(fd, "w", encoding="utf-8") as out:
        json.dump(
            {"name": name, "md5": digests.md5_b64, "size": digests.size, "session": session}, out
        )
    os.replace(tmp, session_file)


async def _forget(session_file: Path | None) -> None:
    if session_file is not None:
        with contextlib.suppress(OSError):
            await asyncio.to_thread(session_file.unlink, missing_ok=True)


def _resume_at(response: Any) -> int:
    """GCS's ``Range: bytes=0-N`` on a 308: resume at N+1, or 0 when it holds nothing."""
    received = (response.headers or {}).get("Range") or (response.headers or {}).get("range")
    if not received or "-" not in received:
        return 0
    return int(received.rsplit("-", 1)[1]) + 1


def _classify_status(status: int, uri: str) -> Exception:
    reason = MediaReason.INVALID_DESTINATION if status == 400 else MediaReason.PROVIDER_DISABLED
    return FileFailed(f"{uri}: the provider refused the write ({status})", reason=reason)


def _classify(exc: Exception, uri: str) -> Exception:
    """A provider error, replicate's rule: a terminal 4xx closes the output, the rest retry."""
    status = getattr(exc, "code", None)
    if isinstance(status, int) and 400 <= status < 500 and status not in (408, 429):
        return _classify_status(status, uri)
    return TransientMediaError(f"{uri}: {type(exc).__name__}: {exc}")


# The Gate B seed index.


@dataclass(frozen=True, slots=True)
class SeedEntry:
    """One verified cached analysis copy."""

    bucket: str
    key: str
    sha256: str
    md5_b64: str
    size: int


class SeedIndex:
    """(source sha256, source size) to a verified Gate B analysis copy, or nothing."""

    def __init__(self, entries: Mapping[str, tuple[int, SeedEntry]]) -> None:
        self._entries = dict(entries)

    def __len__(self) -> int:
        return len(self._entries)

    @classmethod
    def load(cls, path: Path | None) -> "SeedIndex":
        if path is None:
            return cls({})
        document = json.loads(path.read_text(encoding="utf-8"))
        if document.get("recipe") != SEED_RECIPE:
            raise ValueError(
                f"{path} is a seed index for recipe {document.get('recipe')!r}, not {SEED_RECIPE!r}"
            )
        bucket = str(document.get("bucket") or "")
        entries: dict[str, tuple[int, SeedEntry]] = {}
        for raw_sha, entry in (document.get("entries") or {}).items():
            try:
                seed = SeedEntry(
                    bucket=bucket,
                    key=str(entry["analysis_key"]),
                    sha256=str(entry["analysis_sha256"]),
                    md5_b64=str(entry["analysis_md5"]),
                    size=int(entry["analysis_bytes"]),
                )
                raw_bytes = int(entry["raw_bytes"])
            except (KeyError, TypeError, ValueError):
                continue
            if bucket and FINGERPRINT_RE.match(raw_sha) and FINGERPRINT_RE.match(seed.sha256):
                entries[raw_sha] = (raw_bytes, seed)
        return cls(entries)

    def lookup(self, source_sha256: str, source_size: int) -> SeedEntry | None:
        found = self._entries.get(source_sha256)
        if found is None or found[0] != source_size:
            return None
        return found[1]


class Copier(Protocol):
    async def copy_if_absent(self, effect: GcsCopyIfAbsent) -> GcsCreateResult: ...


async def adopt(
    entry: SeedEntry,
    *,
    copier: Copier,
    source_md5: Callable[[str, str], Awaitable[str | None]],
    store_key: Callable[[str], str],
    timeout_seconds: int,
) -> bool:
    """Copy a verified cached analysis copy to its content address; False to encode instead."""
    current = await source_md5(entry.bucket, entry.key)
    if current is None or current != entry.md5_b64:
        logger.warning(
            "a cached analysis copy no longer matches its import; encoding instead",
            extra={"key": entry.key, "expected_md5": entry.md5_b64, "found_md5": current},
        )
        return False
    try:
        result = await copier.copy_if_absent(
            GcsCopyIfAbsent(
                source_bucket=entry.bucket,
                source_blob_name=entry.key,
                blob_name=store_key(entry.sha256),
                content_type=ANALYSIS_MEDIA_TYPE,
                timeout_seconds=timeout_seconds,
            )
        )
    except Exception as exc:
        # The copy gone since the md5 read, a 403, a 5xx, a timeout: each costs an
        # encode, never the command (CR 1). Cancellation is a BaseException and passes.
        logger.warning(
            "a cached analysis copy could not be copied; encoding instead",
            extra={"key": entry.key, "error": f"{type(exc).__name__}: {exc}"},
        )
        return False
    if result.outcome not in (GcsCreateOutcome.WROTE, GcsCreateOutcome.ALREADY_IDENTICAL):
        logger.warning(
            "a cached analysis copy could not be adopted; encoding instead",
            extra={"key": entry.key, "outcome": result.outcome.value},
        )
        return False
    return True
