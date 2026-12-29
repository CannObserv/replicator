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

**A download survives a stop** (#371). Each delivery runs ``-J`` again: the
googlevideo URLs in the info JSON expire (``expire=``, about 6 h), so a previous
delivery's is never reused. A format announced with an exact ``filesize`` downloads
with ``--part --continue``, and its ``<dest>.part`` is kept across a stop beside a
record of the format id and size; the next delivery continues it only when the new
plan names the same pair, and deletes it otherwise. A format with only
``filesize_approx`` has no such identity and runs ``--no-part``, as before. A finished
format is recorded and re-hashed instead of fetched again. The watcher measures the
part file too, so the ceiling holds while it grows.

**A refusal from YouTube holds it** (#384), as Invintus's first 429 holds Invintus.
A failed run whose stderr names a bot challenge, a captcha, yt-dlp's "rate-limited by
YouTube", or any HTTP 429 writes one hold, ``www.youtube.com``: every YouTube source
is canonicalised to that host before yt-dlp runs, and googlevideo is only reached
inside a run the hold stops. The run fails ``origin_refused``, and every later yt-dlp
run is refused before it starts while the hold lasts: until an operator removes it, or for
a set time after a rate limit or a 429 (#446). The age prompt
shares the bot challenge's "Sign in to confirm" prefix, so the marker is "not a bot".

**What a fetched entry's ``url`` is.** The canonical watch URL with the format id
as its fragment (``…watch?v=ID#format=251``). The googlevideo URL that served the
bytes expires within hours and carries this host's egress address, so it is no
lasting identity. The ``sha256`` is.
"""

import asyncio
import json
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

from src.core.errors import MediaReason, PermanentFetchError, TransientMediaError
from src.core.logging import get_logger
from src.worker.browser_egress import SocksGuard
from src.worker.holds import YOUTUBE_HOLD_HOST
from src.worker.media_fetch import (
    Downloaded,
    FileFailed,
    MediaFetcher,
    drop_partial,
    drop_whole,
    hash_file,
    part_of,
    part_record_of,
    read_json,
    record_whole,
    reuse_whole,
    write_json,
)
from src.worker.media_plan import YouTube
from src.worker.media_tools import ToolError, cancel_and_wait, run_tool, yt_dlp_argv

logger = get_logger(__name__)

type Runner = Callable[..., Awaitable[bytes]]

# stderr markers of a failure the next attempt may not see. Never a 429: it holds (#384).
_TRANSIENT_MARKERS = (
    "HTTP Error 500",
    "HTTP Error 502",
    "HTTP Error 503",
    "HTTP Error 504",
    "timed out",
    "Connection reset",
    "Temporary failure in name resolution",
)

# Lowercased stderr markers of YouTube refusing this host, not one video (#384). Checked
# before ``_TRANSIENT_MARKERS``, which a 429 was in before the operator chose to hold on it.
# A challenge comes first: its hold waits for an operator, so it wins over a rate limit
# printed beside it (#446).
_CHALLENGE_MARKERS = ("not a bot", "captcha challenge")
_RATE_LIMIT_MARKERS = ("rate-limited by youtube", "http error 429")


@dataclass(frozen=True, slots=True)
class YtFormat:
    """One format yt-dlp chose: what to ask for, and what it says it is."""

    format_id: str
    ext: str
    vcodec: str | None
    acodec: str | None
    size: int | None
    # The exact ``filesize`` alone, never ``filesize_approx``: what a kept part is matched by.
    filesize: int | None = None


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
        filesize=exact if isinstance(exact := entry.get("filesize"), int) and exact > 0 else None,
    )


def _hold_marker(text: str) -> str | None:
    """The marker in ``text`` that says YouTube refused this host, if any."""
    lowered = text.lower()
    return next((m for m in (*_CHALLENGE_MARKERS, *_RATE_LIMIT_MARKERS) if m in lowered), None)


def _classify(error: ToolError, socks: SocksGuard) -> Exception:
    if socks.refusal is not None:
        return FileFailed(str(socks.refusal), reason=MediaReason.DESTINATION_REFUSED)
    text = str(error)
    if any(marker in text for marker in _TRANSIENT_MARKERS):
        return TransientMediaError(f"yt-dlp: {text}")
    return FileFailed(f"yt-dlp: {text}", reason=MediaReason.EXTRACTOR_FAILED)


async def _run_guarded(fetcher: MediaFetcher, runner: Runner, *args: str, url: str) -> bytes:
    """One yt-dlp run for ``url``: refused while YouTube is held, and holding it on a refusal."""
    # The key the hold is written under, whatever host ``url`` names (CR 2).
    fetcher.refuse_if_held(f"https://{YOUTUBE_HOLD_HOST}/")
    async with SocksGuard(fetcher.guard) as socks:
        argv = yt_dlp_argv("--proxy", f"socks5h://{socks.host}:{socks.port}", *args)
        try:
            out = await runner(argv)
        except ToolError as exc:
            if socks.refusal is None and (marker := _hold_marker(str(exc))) is not None:
                raise _hold_youtube(fetcher, url, marker, exc) from exc
            raise _classify(exc, socks) from exc
        except PermanentFetchError as exc:
            raise FileFailed(str(exc), reason=MediaReason.DESTINATION_REFUSED) from exc
        if socks.refusal is not None:
            raise FileFailed(str(socks.refusal), reason=MediaReason.DESTINATION_REFUSED)
        return out


def _hold_youtube(fetcher: MediaFetcher, url: str, marker: str, error: ToolError) -> FileFailed:
    # A 429's status is known (CR 4); a challenge has none, and its detail says what held it.
    status = 429 if marker == "http error 429" else 0
    hold = fetcher.holds.hold(
        YOUTUBE_HOLD_HOST,
        status=status,
        detail=f"yt-dlp reported {marker!r} for {url[:200]}",
        temporary=marker in _RATE_LIMIT_MARKERS,
    )
    # The hold first: the fact's detail is cut, and yt-dlp's text is long (#446).
    return FileFailed(
        f"{hold.refusal}; yt-dlp: {error}",
        reason=MediaReason.ORIGIN_REFUSED,
        status_code=status or None,
    )


async def youtube_plan(
    fetcher: MediaFetcher, source: YouTube, workdir: Path, *, runner: Runner = run_tool
) -> YtPlan:
    """Resolve ``source`` once; the info JSON is kept in ``workdir`` for the downloads."""
    out = await _run_guarded(
        fetcher,
        runner,
        "--no-playlist", "-J", "-f", "bestvideo+bestaudio/best", source.url,
        url=source.url,
    )  # fmt: skip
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
    url = f"{source.url}#format={fmt.format_id}"
    identity = {"format_id": fmt.format_id, "filesize": fmt.filesize}
    kept = await asyncio.to_thread(reuse_whole, url, dest, **identity)
    if kept is not None:
        return kept
    if fmt.size is not None and fmt.size > fetcher.max_bytes:
        raise _too_large(source, fmt, fmt.size, fetcher.max_bytes)
    resumable = fmt.filesize is not None
    have = await asyncio.to_thread(_kept_part, dest, url, identity if resumable else None)
    # Claimed for the download (#370), shrinking as the file grows.
    with fetcher.room(dest.parent, max((fmt.size or 0) - have, 0)) as claim:
        if resumable:
            await asyncio.to_thread(write_json, part_record_of(dest), {"url": url, **identity})
        args = (
            "--load-info-json", str(plan.info_path), "-f", fmt.format_id, "-o", str(dest),
            *(("--part", "--continue") if resumable else ("--no-part",)),
            "--no-mtime", "--no-progress", "--max-filesize", str(fetcher.max_bytes),
        )  # fmt: skip
        download = asyncio.ensure_future(_run_guarded(fetcher, runner, *args, url=url))
        try:
            while not download.done():
                await asyncio.wait({download}, timeout=poll_seconds)
                size = await asyncio.to_thread(_growing, dest)
                if size is not None:
                    claim.wrote(size - have)
                if size is not None and size > fetcher.max_bytes:
                    await cancel_and_wait(download)
                    raise _too_large(source, fmt, size, fetcher.max_bytes)
            await download
        except FileFailed:
            await _abandon(download, dest, keep_part=False)
            raise
        except BaseException:
            # A stop, the deadline, a transient yt-dlp failure: a matched part is kept.
            await _abandon(download, dest, keep_part=resumable)
            raise
    if await asyncio.to_thread(_size_of, dest) is None:
        # yt-dlp exits 0 and writes nothing when --max-filesize refuses a format.
        await asyncio.to_thread(drop_partial, dest)
        raise _too_large(source, fmt, None, fetcher.max_bytes)
    digest, size = await asyncio.to_thread(hash_file, dest)
    if size > fetcher.max_bytes:
        await asyncio.to_thread(_drop_all, dest)
        raise _too_large(source, fmt, size, fetcher.max_bytes)
    fetched_at = datetime.now(UTC)
    await asyncio.to_thread(_record_whole, dest, url, digest, size, fetched_at, identity)
    return Downloaded(
        url=url,
        path=dest,
        sha256=digest,
        size_bytes=size,
        content_type=None,
        fetched_at=fetched_at,
    )


async def _abandon(download: asyncio.Future, dest: Path, *, keep_part: bool) -> None:
    """Stop yt-dlp, then delete what it wrote: an unverified whole file always."""
    try:
        if not download.done():
            await cancel_and_wait(download)
    finally:
        await asyncio.to_thread(drop_whole if keep_part else _drop_all, dest)


def _drop_all(dest: Path) -> None:
    drop_whole(dest)
    drop_partial(dest)


def _kept_part(dest: Path, url: str, identity: dict | None) -> int:
    """The bytes a kept part holds for this format, or 0 once a mismatched one is gone."""
    part = part_of(dest)
    record = read_json(part_record_of(dest))
    matches = (
        identity is not None
        and record is not None
        and record.get("url") == url
        and all(record.get(k) == v for k, v in identity.items())
    )
    if not matches or not part.is_file():
        drop_partial(dest)
        return 0
    return part.stat().st_size


def _record_whole(
    dest: Path, url: str, digest: str, size: int, fetched_at: datetime, identity: dict
) -> None:
    # yt-dlp renamed its part already.
    part_of(dest).unlink(missing_ok=True)
    record_whole(
        dest,
        {
            "url": url,
            "sha256": digest,
            "size_bytes": size,
            "content_type": None,
            "fetched_at": fetched_at.isoformat(),
            **identity,
        },
    )


def _growing(dest: Path) -> int | None:
    """The larger of the file and its part: whichever yt-dlp is writing."""
    sizes = [s for s in (_size_of(dest), _size_of(part_of(dest))) if s is not None]
    return max(sizes) if sizes else None


def _size_of(path: Path) -> int | None:
    """The file's size so far, or None before yt-dlp has made it."""
    try:
        return path.stat().st_size
    except FileNotFoundError:
        return None


def _too_large(source: YouTube, fmt: YtFormat, size: int | None, maximum: int) -> FileFailed:
    what = "is over" if size is None else f"is {size} bytes, over"
    return FileFailed(
        f"{source.url} format {fmt.format_id} {what} the {maximum}-byte media ceiling",
        reason=MediaReason.MEDIA_TOO_LARGE,
    )
