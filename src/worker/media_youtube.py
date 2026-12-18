"""YouTube media through yt-dlp, every connection behind the SOCKS guard (#362).

**Extract once, download by format.** ``-J`` resolves the video and picks
``bestvideo+bestaudio`` (or ``best`` where only a muxed file exists). The info
JSON is kept in scratch and handed back with ``--load-info-json``, so each
download asks YouTube only for the bytes and doesn't extract again.

**yt-dlp opens its own connections, so it runs behind** :class:`SocksGuard`, the
per-connection destination guard capture's browser uses (#138): ``socks5h://``
sends the hostname, the guard resolves it, checks every answer, and dials what it
checked. A refused connection fails the file ``destination_refused``.

**The ceiling** is checked against the announced size before a download, passed
to yt-dlp as ``--max-filesize``, and enforced by watching the file grow: past it,
the download is cancelled and the file deleted.

**What a fetched entry's ``url`` is.** The canonical watch URL with the format id
as its fragment (``…watch?v=ID#format=251``). The googlevideo URL that served the
bytes expires within hours and carries this host's egress address, so it is no
lasting identity. The ``sha256`` is.
"""

import asyncio
import contextlib
import hashlib
import json
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

from src.core.errors import MediaReason, PermanentFetchError, TransientMediaError
from src.core.logging import get_logger
from src.worker.browser_egress import SocksGuard
from src.worker.media_fetch import Downloaded, FileFailed, MediaFetcher
from src.worker.media_plan import YouTube
from src.worker.media_tools import ToolError, run_tool, yt_dlp_argv

logger = get_logger(__name__)

type Runner = Callable[..., Awaitable[bytes]]

# stderr markers of a failure the next attempt may not see.
_TRANSIENT_MARKERS = (
    "HTTP Error 429",
    "HTTP Error 500",
    "HTTP Error 502",
    "HTTP Error 503",
    "HTTP Error 504",
    "timed out",
    "Connection reset",
    "Temporary failure in name resolution",
)
_HASH_CHUNK = 1024 * 1024


@dataclass(frozen=True, slots=True)
class YtFormat:
    """One format yt-dlp chose: what to ask for, and what it says it is."""

    format_id: str
    ext: str
    vcodec: str | None
    acodec: str | None
    size: int | None


@dataclass(frozen=True, slots=True)
class YtPlan:
    """A resolved video: separate video and audio, or one muxed ``single`` file."""

    info_path: Path
    video: YtFormat | None
    audio: YtFormat | None
    single: YtFormat | None


def _codec(value: object) -> str | None:
    return None if value in (None, "none") else str(value)


def _format(entry: dict) -> YtFormat:
    size = entry.get("filesize") or entry.get("filesize_approx")
    return YtFormat(
        format_id=str(entry.get("format_id") or ""),
        ext=str(entry.get("ext") or ""),
        vcodec=_codec(entry.get("vcodec")),
        acodec=_codec(entry.get("acodec")),
        size=int(size) if isinstance(size, int | float) else None,
    )


def _classify(error: ToolError, socks: SocksGuard) -> Exception:
    if socks.refusal is not None:
        return FileFailed(str(socks.refusal), reason=MediaReason.DESTINATION_REFUSED)
    text = str(error)
    if any(marker in text for marker in _TRANSIENT_MARKERS):
        return TransientMediaError(f"yt-dlp: {text}")
    return FileFailed(f"yt-dlp: {text}", reason=MediaReason.EXTRACTOR_FAILED)


async def _run_guarded(fetcher: MediaFetcher, runner: Runner, *args: str) -> bytes:
    async with SocksGuard(fetcher.guard) as socks:
        argv = yt_dlp_argv("--proxy", f"socks5h://{socks.host}:{socks.port}", *args)
        try:
            out = await runner(argv)
        except ToolError as exc:
            raise _classify(exc, socks) from exc
        except PermanentFetchError as exc:
            raise FileFailed(str(exc), reason=MediaReason.DESTINATION_REFUSED) from exc
        if socks.refusal is not None:
            raise FileFailed(str(socks.refusal), reason=MediaReason.DESTINATION_REFUSED)
        return out


async def youtube_plan(
    fetcher: MediaFetcher, source: YouTube, workdir: Path, *, runner: Runner = run_tool
) -> YtPlan:
    """Resolve ``source`` once; the info JSON is kept in ``workdir`` for the downloads."""
    out = await _run_guarded(
        fetcher, runner, "--no-playlist", "-J", "-f", "bestvideo+bestaudio/best", source.url
    )
    try:
        info = json.loads(out)
    except ValueError as exc:
        raise FileFailed("yt-dlp printed no JSON", reason=MediaReason.EXTRACTOR_FAILED) from exc
    if not isinstance(info, dict):
        raise FileFailed("yt-dlp printed no video", reason=MediaReason.EXTRACTOR_FAILED)
    info_path = workdir / "youtube-info.json"
    info_path.write_text(json.dumps(info), encoding="utf-8")
    requested = [e for e in info.get("requested_formats") or [] if isinstance(e, dict)]
    if requested:
        formats = [_format(e) for e in requested]
        video = next((f for f in formats if f.vcodec and not f.acodec), None)
        audio = next((f for f in formats if f.acodec and not f.vcodec), None)
        if video is not None and audio is not None:
            return YtPlan(info_path=info_path, video=video, audio=audio, single=None)
    if not info.get("format_id"):
        raise FileFailed("yt-dlp chose no format", reason=MediaReason.EXTRACTOR_FAILED)
    return YtPlan(info_path=info_path, video=None, audio=None, single=_format(info))


async def youtube_download(
    fetcher: MediaFetcher,
    source: YouTube,
    plan: YtPlan,
    fmt: YtFormat,
    dest: Path,
    *,
    runner: Runner = run_tool,
    poll_seconds: float = 1.0,
) -> Downloaded:
    """One format of ``plan`` to ``dest``, under the ceiling, hashed once it is whole."""
    if fmt.size is not None and fmt.size > fetcher.max_bytes:
        raise _too_large(source, fmt, fmt.size, fetcher.max_bytes)
    fetcher.ensure_room(dest.parent, fmt.size or 0)
    args = (
        "--load-info-json", str(plan.info_path), "-f", fmt.format_id, "-o", str(dest),
        "--no-part", "--no-mtime", "--no-progress", "--max-filesize", str(fetcher.max_bytes),
    )  # fmt: skip
    download = asyncio.ensure_future(_run_guarded(fetcher, runner, *args))
    try:
        while not download.done():
            await asyncio.wait({download}, timeout=poll_seconds)
            size = await asyncio.to_thread(_size_of, dest)
            if size is not None and size > fetcher.max_bytes:
                download.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await download
                raise _too_large(source, fmt, size, fetcher.max_bytes)
        await download
    except BaseException:
        if not download.done():
            download.cancel()
            with contextlib.suppress(BaseException):
                await download
        await asyncio.to_thread(dest.unlink, missing_ok=True)
        raise
    if await asyncio.to_thread(_size_of, dest) is None:
        # yt-dlp exits 0 and writes nothing when --max-filesize refuses a format.
        raise _too_large(source, fmt, None, fetcher.max_bytes)
    digest, size = await asyncio.to_thread(_hash_file, dest)
    if size > fetcher.max_bytes:
        await asyncio.to_thread(dest.unlink, missing_ok=True)
        raise _too_large(source, fmt, size, fetcher.max_bytes)
    return Downloaded(
        url=f"{source.url}#format={fmt.format_id}",
        path=dest,
        sha256=digest,
        size_bytes=size,
        content_type=None,
        fetched_at=datetime.now(UTC),
    )


def _size_of(path: Path) -> int | None:
    """The file's size so far, or None before yt-dlp has made it."""
    try:
        return path.stat().st_size
    except FileNotFoundError:
        return None


def _hash_file(path: Path) -> tuple[str, int]:
    digest = hashlib.sha256()
    size = 0
    with path.open("rb") as f:
        while chunk := f.read(_HASH_CHUNK):
            digest.update(chunk)
            size += len(chunk)
    return digest.hexdigest(), size


def _too_large(source: YouTube, fmt: YtFormat, size: int | None, maximum: int) -> FileFailed:
    what = "is over" if size is None else f"is {size} bytes, over"
    return FileFailed(
        f"{source.url} format {fmt.format_id} {what} the {maximum}-byte media ceiling",
        reason=MediaReason.MEDIA_TOO_LARGE,
    )
