"""ffprobe, ffmpeg and yt-dlp, as killable subprocesses on local files (#362).

**ffmpeg never touches the network.** Every input is a scratch file, and every
argv here carries ``-protocol_whitelist file`` as an input option, so a crafted
container (an HLS playlist, a ``concat`` list) can't make it open a URL. yt-dlp
does connect, and only through the SOCKS guard (``src/worker/media_fetch.py``).

**A child never outlives its caller.** :func:`run_tool` starts each tool in its
own session and kills the whole group when the awaiting task is cancelled, which
is how a stop or the per-command deadline reaches a running encode.

**A child sees no inherited secrets.** The environment is rebuilt from
``PATH`` and a UTF-8 locale. The worker's environment carries this host's
configuration, and a tool reading untrusted media has no use for it.

**Times are integer microseconds, parsed as decimals** (:func:`to_us`). ffprobe
prints seconds as text, and the CLI compares these values exactly, so no float
is ever involved.
"""

import asyncio
import contextlib
import ctypes
import ctypes.util
import json
import os
import signal
import sys
from dataclasses import dataclass
from decimal import ROUND_HALF_EVEN, Decimal, InvalidOperation
from pathlib import Path

from src.core.logging import get_logger

logger = get_logger(__name__)

# archiver#410 §3: the ANALYSIS + BITEXACT lists of cannobserv `scripts/align_fixtures.py`
# v0.54.8. `analysis-audio/1` names exactly this; a change here is a new rendition id.
ANALYSIS_RECIPE = (
    "-vn", "-ac", "1", "-ar", "16000", "-c:a", "libopus", "-b:a", "24k",
    "-fflags", "+bitexact", "-flags:a", "+bitexact", "-map_metadata", "-1", "-f", "ogg",
)  # fmt: skip
ANALYSIS_MEDIA_TYPE = "audio/ogg"

# Input options on every ffmpeg and ffprobe run: local files only, no stdin.
_LOCAL_ONLY = ("-protocol_whitelist", "file")
_FFMPEG = ("ffmpeg", "-nostdin", "-hide_banner", "-loglevel", "error", "-y")
# How much of a failing tool's stderr reaches the journal and a fact's detail.
_STDERR_TAIL = 600

_WEBM_VIDEO = frozenset({"vp8", "vp9", "av1"})
_WEBM_AUDIO = frozenset({"opus", "vorbis"})
_MP4_VIDEO = frozenset({"h264", "hevc", "av1"})
_MP4_AUDIO = frozenset({"aac", "alac", "mp3"})


class ToolError(RuntimeError):
    """A tool exited non-zero. The message ends with the tail of its stderr."""


@dataclass(frozen=True, slots=True)
class Probe:
    """What ffprobe says about one file: enough to name it and plan its outputs.

    ``has_video`` ignores cover art (``attached_pic``), so an MP3 with a picture is
    audio. ``audio_codec`` and ``video_codec`` are the first such stream's.
    """

    format_names: tuple[str, ...]
    has_video: bool
    has_audio: bool
    audio_codec: str | None
    video_codec: str | None
    start_us: int | None
    duration_us: int | None


@dataclass(frozen=True, slots=True)
class FfmpegPlan:
    """An ffmpeg argv and the media type of what it writes."""

    argv: list[str]
    media_type: str


def to_us(value: str | None) -> int | None:
    """Seconds as ffprobe prints them, to integer microseconds, half to even."""
    if value is None:
        return None
    try:
        seconds = Decimal(value)
    except InvalidOperation:
        return None
    if not seconds.is_finite():
        return None
    return int((seconds * 1_000_000).to_integral_value(rounding=ROUND_HALF_EVEN))


def parse_probe(payload: dict) -> Probe:
    """ffprobe's ``-show_format -show_streams -of json`` output, read defensively."""
    fmt = payload.get("format") or {}
    streams = [s for s in payload.get("streams") or [] if isinstance(s, dict)]
    video = [
        s
        for s in streams
        if s.get("codec_type") == "video" and not (s.get("disposition") or {}).get("attached_pic")
    ]
    audio = [s for s in streams if s.get("codec_type") == "audio"]
    duration = to_us(fmt.get("duration"))
    return Probe(
        format_names=tuple(str(fmt.get("format_name") or "").split(",")),
        has_video=bool(video),
        has_audio=bool(audio),
        audio_codec=audio[0].get("codec_name") if audio else None,
        video_codec=video[0].get("codec_name") if video else None,
        start_us=to_us(fmt.get("start_time")),
        duration_us=duration if duration is not None and duration >= 0 else None,
    )


def media_type_for(probed: Probe) -> str | None:
    """The media type to file these bytes under, or ``None`` for one this service doesn't keep.

    Only the seven types co-core's ``extension_for_media_type`` names: anything else
    would be written as ``.bin``, which no reader of the tree expects.
    """
    names = set(probed.format_names)
    if not (probed.has_audio or probed.has_video):
        return None
    if "mp3" in names and not probed.has_video:
        return "audio/mpeg"
    if "mp4" in names or "mov" in names:
        return "video/mp4" if probed.has_video else "audio/mp4"
    if "ogg" in names and not probed.has_video:
        return "audio/ogg"
    if "webm" in names or "matroska" in names:
        webm = (probed.video_codec is None or probed.video_codec in _WEBM_VIDEO) and (
            probed.audio_codec is None or probed.audio_codec in _WEBM_AUDIO
        )
        if webm:
            return "video/webm" if probed.has_video else "audio/webm"
        return "video/x-matroska" if probed.has_video else None
    return None


def analysis_argv(source: Path, out: Path) -> list[str]:
    """``analysis-audio/1`` from ``source``: the recipe, and nothing that changes bytes."""
    return [*_FFMPEG, *_LOCAL_ONLY, "-i", str(source), *ANALYSIS_RECIPE, str(out)]


def audio_copy_plan(probed: Probe, source: Path, out: Path) -> FfmpegPlan | None:
    """``audio_track`` as a stream copy, or ``None`` if no kept container holds the codec."""
    codec = probed.audio_codec
    if codec in ("aac", "alac"):
        fmt, media_type = "mp4", "audio/mp4"
    elif codec in _WEBM_AUDIO:
        fmt, media_type = "webm", "audio/webm"
    elif codec == "mp3":
        fmt, media_type = "mp3", "audio/mpeg"
    else:
        return None
    argv = [
        *_FFMPEG, *_LOCAL_ONLY, "-i", str(source),
        "-map", "0:a:0", "-vn", "-c:a", "copy", "-f", fmt, str(out),
    ]  # fmt: skip
    return FfmpegPlan(argv=argv, media_type=media_type)


def remux_plan(
    video_codec: str | None, audio_codec: str | None, video: Path, audio: Path, out: Path
) -> FfmpegPlan:
    """``full`` from separately served video and audio, copied, never re-encoded."""
    if video_codec in _WEBM_VIDEO and audio_codec in _WEBM_AUDIO:
        fmt, media_type = "webm", "video/webm"
    elif video_codec in _MP4_VIDEO and audio_codec in _MP4_AUDIO:
        fmt, media_type = "mp4", "video/mp4"
    else:
        fmt, media_type = "matroska", "video/x-matroska"
    argv = [
        *_FFMPEG, *_LOCAL_ONLY, "-i", str(video), *_LOCAL_ONLY, "-i", str(audio),
        "-map", "0:v:0", "-map", "1:a:0", "-c", "copy", "-f", fmt, str(out),
    ]  # fmt: skip
    return FfmpegPlan(argv=argv, media_type=media_type)


def _tool_env() -> dict[str, str]:
    return {"PATH": os.environ.get("PATH", "/usr/bin:/bin"), "LC_ALL": "C.UTF-8"}


async def run_tool(argv: list[str], *, cwd: Path | None = None) -> bytes:
    """Run ``argv`` to completion and return its stdout, or raise ``ToolError``.

    Cancelled, it kills the child's whole process group and waits for it, then
    re-raises: nothing it started is left behind.
    """
    process = await asyncio.create_subprocess_exec(
        *argv,
        stdin=asyncio.subprocess.DEVNULL,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
        env=_tool_env(),
        cwd=cwd,
        start_new_session=True,
    )
    try:
        stdout, stderr = await process.communicate()
    except BaseException:
        with contextlib.suppress(ProcessLookupError):
            os.killpg(process.pid, signal.SIGKILL)
        with contextlib.suppress(Exception):
            await process.wait()
        raise
    if process.returncode != 0:
        tail = stderr.decode("utf-8", "replace").strip()[-_STDERR_TAIL:]
        raise ToolError(f"{Path(argv[0]).name} exited {process.returncode}: {tail}")
    return stdout


async def cancel_and_wait(task: asyncio.Future, grace: float | None = None) -> bool:
    """Cancel ``task`` and wait for it to finish, up to ``grace`` seconds; True if it did.

    ``asyncio.wait`` rather than ``await task`` under ``suppress`` (CR 3): it never
    raises the task's own outcome, so nothing needs suppressing, and a cancellation
    of the *caller* still propagates instead of being eaten as the child's.
    """
    task.cancel()
    done, _ = await asyncio.wait({task}, timeout=grace)
    return task in done


async def probe(path: Path) -> Probe:
    """ffprobe ``path``; a file it can't read is a ``ToolError``."""
    out = await run_tool(
        [
            "ffprobe",
            "-v",
            "error",
            *_LOCAL_ONLY,
            "-show_format",
            "-show_streams",
            "-of",
            "json",
            str(path),
        ]  # fmt: skip
    )
    try:
        payload = json.loads(out)
    except ValueError as exc:
        raise ToolError(f"ffprobe printed no JSON: {exc}") from exc
    return parse_probe(payload if isinstance(payload, dict) else {})


def yt_dlp_argv(*args: str) -> list[str]:
    """yt-dlp from the release venv, as a module: the version ``uv.lock`` pins."""
    return [sys.executable, "-m", "yt_dlp", "--ignore-config", "--no-cache-dir", *args]


def libopus_version() -> str:
    """The system libopus's own version string, the library ffmpeg links."""
    name = ctypes.util.find_library("opus")
    if name is None:
        return "unknown"
    library = ctypes.CDLL(name)
    library.opus_get_version_string.restype = ctypes.c_char_p
    return library.opus_get_version_string().decode("ascii", "replace")


async def tool_versions() -> dict[str, str]:
    """The versions a ``media_stored`` fact reports: two builds may encode differently."""
    ffmpeg = (await run_tool(["ffmpeg", "-version"])).decode("utf-8", "replace")
    first = ffmpeg.splitlines()[0].split() if ffmpeg else []
    yt_dlp = (await run_tool(yt_dlp_argv("--version"))).decode("utf-8", "replace").strip()
    return {
        "ffmpeg": first[2] if len(first) > 2 else "unknown",
        "libopus": libopus_version(),
        "yt-dlp": yt_dlp or "unknown",
    }
