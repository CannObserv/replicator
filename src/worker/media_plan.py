"""What a ``content.media`` command asks for, checked before anything is fetched (#362).

Two pure steps, both refusals in co-core's vocabulary (archiver#410 §2, §7):

- :func:`check_outputs` holds the consumer class to what the Emit twin promises:
  outputs from the closed four, none repeated, and a destination exactly when a kept
  output is asked for, with one stem per kept output. co-core decodes all of these on
  purpose (#283), so Replicator can refuse them ``invalid_request_options``.
- :func:`classify_source` names the extractor. **TVW is never fetched through its watch
  page** (cli#1557): a ``tvw.org/watch/?eventID=N`` or ``tvw.org/video/<slug>-N/`` URL
  yields its event id and the Invintus API does the rest. A YouTube URL is reduced to
  its canonical watch URL, so yt-dlp never sees anything a command could use to pick
  another extractor. Every
  other ``http(s)`` URL is plain HTTP; one that answers HTML is refused at the fetch,
  because a page is a platform no extractor here serves.
"""

import re
from dataclasses import dataclass
from typing import get_args
from urllib.parse import parse_qs, urlsplit

from co_core.pure.models.changes import ContentMediaCommand, MediaKeptStorageClass

from src.core.errors import MediaReason, PermanentMediaError

FULL = "full"
AUDIO_TRACK = "audio_track"
AUDIO_RENDITION = "audio_rendition"
ANALYSIS = "analysis-audio/1"
OUTPUTS = (FULL, AUDIO_TRACK, AUDIO_RENDITION, ANALYSIS)
# The outputs filed at the destination; the analysis copy is Replicator's own store.
KEPT = frozenset({FULL, AUDIO_TRACK, AUDIO_RENDITION})
# The GCS classes a kept original may be written at (#388): co-core's, so the issuer's
# Emit and this check accept the same four.
KEPT_STORAGE_CLASSES = frozenset(get_args(MediaKeptStorageClass))

# TVW's Invintus client (archiver#410 §7), used unless the URL names another.
DEFAULT_INVINTUS_CLIENT = "9375922947"

_YOUTUBE_HOSTS = frozenset({"youtube.com", "m.youtube.com", "youtu.be"})
_TVW_HOSTS = frozenset({"tvw.org"})
# TVW's own page path, ending in the 10-digit event id (Gate B's form, CR 15).
_TVW_VIDEO_PATH = re.compile(r"/video/[^/]+-(\d{10})/?\Z")
_DRIVE_HOSTS = frozenset({"drive.google.com", "docs.google.com"})
# Invintus's own host for downloads: plain HTTP, paced and held as Invintus.
INVINTUS_DOWNLOAD_HOST = "m-download.invintus.com"
_VIDEO_ID = re.compile(r"[A-Za-z0-9_-]{11}\Z")
_DIGITS = re.compile(r"[0-9]{1,20}\Z")
_PATH_ID_SEGMENTS = frozenset({"live", "embed", "shorts"})


@dataclass(frozen=True, slots=True)
class YouTube:
    """A YouTube video, through yt-dlp, by its canonical watch URL."""

    video_id: str
    url: str


@dataclass(frozen=True, slots=True)
class Invintus:
    """An Invintus event (TVW's player), resolved through the Invintus API."""

    event_id: str
    client_id: str


@dataclass(frozen=True, slots=True)
class Http:
    """A file at a plain URL, fetched through the destination guard."""

    url: str


@dataclass(frozen=True, slots=True)
class Drive:
    """A Drive file, through a ``gdrive-<role>`` alias."""

    url: str


type Source = YouTube | Invintus | Http | Drive


def _invalid(detail: str) -> PermanentMediaError:
    return PermanentMediaError(detail, reason=MediaReason.INVALID_REQUEST_OPTIONS)


def check_outputs(command: ContentMediaCommand) -> tuple[str, ...]:
    """The requested outputs, in the command's order, or the refusal that closes it."""
    outputs = list(command.outputs)
    if not outputs:
        raise _invalid("outputs is empty; name at least one")
    unknown = sorted({o for o in outputs if o not in OUTPUTS})
    if unknown:
        raise _invalid(f"unknown outputs {unknown}; known: {list(OUTPUTS)}")
    repeated = sorted({o for o in outputs if outputs.count(o) > 1})
    if repeated:
        raise _invalid(f"outputs names each output once; repeated: {repeated}")
    kept = {o for o in outputs if o in KEPT}
    destination = command.destination
    if destination is None:
        if kept:
            raise _invalid(f"outputs {sorted(kept)} are filed at a destination, but it is None")
        return tuple(outputs)
    if not kept:
        raise _invalid("destination must be None when only analysis-audio/1 is requested")
    if set(destination.stems) != kept:
        raise _invalid(
            f"destination.stems must name exactly {sorted(kept)}; got {sorted(destination.stems)}"
        )
    blank = sorted(o for o, stem in destination.stems.items() if not stem.strip())
    if blank:
        raise _invalid(f"destination.stems is blank for {blank}")
    return tuple(outputs)


@dataclass(frozen=True, slots=True)
class Keep:
    """The issuer asked for each kept output in the permanent store too (#388).

    ``storage_class`` is the class each copy is written at; ``None`` is the bucket's
    default. Set at write and never changed by Replicator, whose writer has no
    ``update`` (decision 6).
    """

    storage_class: str | None


def check_keep(command: ContentMediaCommand) -> Keep | None:
    """The issuer's opt-in to keep the originals, or the refusal that closes the command.

    Refused before any request (decision 1): a class outside GCS's four, or a class
    sent without ``keep_originals``, which asks for a class of nothing. The opt-in with
    only ``analysis-audio/1`` requested is a no-op, not a refusal: that output is in the
    permanent store already.
    """
    storage_class = command.kept_storage_class
    if storage_class is not None and storage_class not in KEPT_STORAGE_CLASSES:
        raise _invalid(
            f"kept_storage_class {storage_class!r} is not one of {sorted(KEPT_STORAGE_CLASSES)}"
        )
    if not command.keep_originals:
        if storage_class is not None:
            raise _invalid("kept_storage_class is set but keep_originals is not")
        return None
    return Keep(storage_class=storage_class)


def classify_source(url: str) -> Source:
    """The extractor for ``url``, or ``not_fetchable`` / ``unsupported_source``."""
    try:
        parts = urlsplit(url)
    except ValueError as exc:
        raise _not_fetchable(url) from exc
    host = (parts.hostname or "").lower()
    if parts.scheme not in ("http", "https") or not host:
        raise _not_fetchable(url)
    bare = host.removeprefix("www.")
    query = parse_qs(parts.query)
    if bare in _YOUTUBE_HOSTS:
        return _youtube(bare, parts.path, query, url)
    if bare in _TVW_HOSTS:
        if parts.path.rstrip("/") == "/watch":
            return _invintus(query, url)
        slug = _TVW_VIDEO_PATH.fullmatch(parts.path)
        if slug is None:
            raise _unsupported(
                url, "only tvw.org/watch/?eventID=N or tvw.org/video/<slug>-N/ is resolvable"
            )
        return Invintus(event_id=slug.group(1), client_id=DEFAULT_INVINTUS_CLIENT)
    if bare.endswith(".invintus.com") and bare != INVINTUS_DOWNLOAD_HOST:
        return _invintus(query, url)
    if bare in _DRIVE_HOSTS:
        return Drive(url=url)
    return Http(url=url)


def _youtube(host: str, path: str, query: dict[str, list[str]], url: str) -> YouTube:
    segments = [s for s in path.split("/") if s]
    candidate = ""
    if host == "youtu.be" and segments:
        candidate = segments[0]
    elif segments[:1] == ["watch"]:
        candidate = (query.get("v") or [""])[0]
    elif len(segments) >= 2 and segments[0] in _PATH_ID_SEGMENTS:
        candidate = segments[1]
    if not _VIDEO_ID.fullmatch(candidate):
        raise _unsupported(url, "it names no YouTube video")
    return YouTube(video_id=candidate, url=f"https://www.youtube.com/watch?v={candidate}")


def _invintus(query: dict[str, list[str]], url: str) -> Invintus:
    event = (query.get("eventID") or [""])[0]
    if not _DIGITS.fullmatch(event):
        raise _unsupported(url, "it names no numeric eventID")
    client = (query.get("clientID") or [""])[0]
    return Invintus(
        event_id=event, client_id=client if _DIGITS.fullmatch(client) else DEFAULT_INVINTUS_CLIENT
    )


def _not_fetchable(url: str) -> PermanentMediaError:
    return PermanentMediaError(
        f"{url[:200]!r} is not an http(s) URL with a host", reason=MediaReason.NOT_FETCHABLE
    )


def _unsupported(url: str, why: str) -> PermanentMediaError:
    return PermanentMediaError(f"{url[:200]!r}: {why}", reason=MediaReason.UNSUPPORTED_SOURCE)
