"""The held hosts: which origins nothing here may ask until an operator clears them.

Media sets a hold (#362 for Invintus, #384 for YouTube); **every** path that asks an
origin for something obeys it (#390): fetch, browser fetch, capture and media. Fetch and
capture never set one: a 429 or a 503 there is a temporary answer, which the pacer's
escalation already handles. One book, built beside the shared pacer whether or not media
is on.

Its own module so the fetch path reads holds without importing the media fetcher. A hold
is keyed by the host a request names, as pacing is, so a redirect fetch's driver follows
onto a held host is not caught (docs/POLITENESS.md).
"""

import json
import os
import re
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

from src.core.logging import get_logger

logger = get_logger(__name__)

# YouTube's names, less any ``www.``. One origin, so one hold (#384).
YOUTUBE_HOSTS = frozenset({"youtube.com", "m.youtube.com", "youtu.be"})
YOUTUBE_HOLD_HOST = "www.youtube.com"

# DNS characters only: anything else never names a file here.
_FILE_NAME = re.compile(r"[a-z0-9-][a-z0-9.-]{0,252}\Z")
_DETAIL_CHARS = 300


def _normal(host: str) -> str:
    """Lowercase, without the root dot: ``example.org.`` is the same server."""
    return host.lower().rstrip(".")


def is_invintus(host: str | None) -> bool:
    """Whether ``host`` is Invintus's, and so paced and held by the operator's rules."""
    name = _normal(host or "")
    return name == "invintus.com" or name.endswith(".invintus.com")


def hold_key(host: str) -> str:
    """The one name ``host`` is held under."""
    name = _normal(host)
    return YOUTUBE_HOLD_HOST if name.removeprefix("www.") in YOUTUBE_HOSTS else name


@dataclass(frozen=True, slots=True)
class Hold:
    """A held host: what stopped it, and when."""

    host: str
    status: int
    held_at: str
    detail: str

    @property
    def refusal(self) -> str:
        """Why a request to this host is refused, for the fact's ``detail`` and the journal."""
        # A YouTube challenge has no status (#384): its detail says what held it.
        why = f"HTTP {self.status}" if self.status else (self.detail or "no reason recorded")
        return (
            f"{self.host} is held since {self.held_at or 'an earlier refusal'} "
            f"({why}); an operator clears it"
        )


class HoldBook:
    """The held hosts, one file each, so a hold outlives a restart.

    Written only by media; removed only by an operator (``rm <dir>/<host>``). Read on every
    request, so a cleared hold takes effect on the next one without a restart.
    """

    def __init__(self, directory: Path) -> None:
        self._directory = directory

    def file_for(self, host: str) -> Path:
        """The file that holds ``host``; ``ValueError`` for a name no file could carry."""
        key = hold_key(host)
        if not _FILE_NAME.match(key):
            raise ValueError(f"not a host name: {host!r}")
        return self._directory / key

    def held(self, host: str) -> Hold | None:
        """``host``'s hold, or ``None``.

        **Only "no such file" means not held.** Any other ``OSError`` is raised: a hold
        that can't be read must not read as permission to ask.
        """
        try:
            path = self.file_for(host)
        except ValueError:
            return None
        try:
            raw = path.read_bytes()
        except FileNotFoundError:
            return None
        try:
            data = json.loads(raw)
            return Hold(
                host=path.name,
                status=int(data.get("status", 0)),
                held_at=str(data.get("held_at", "")),
                detail=str(data.get("detail", "")),
            )
        except (ValueError, TypeError, AttributeError):
            # A file an operator hand-edited still holds the host, UTF-8 or not.
            detail = raw.decode("utf-8", errors="replace")[:_DETAIL_CHARS]
            return Hold(host=path.name, status=0, held_at="", detail=detail)

    def hold(self, host: str, *, status: int, detail: str) -> None:
        path = self.file_for(host)
        self._directory.mkdir(parents=True, exist_ok=True)
        record = {
            "host": path.name,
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
            extra={"host": path.name, "status": status, "hold_file": str(path)},
        )
