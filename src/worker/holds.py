"""The held hosts: which origins nothing here may ask, and until when.

Media sets a hold (#362 for Invintus, #384 for YouTube); **every** path that asks an
origin for something obeys it (#390): fetch, browser fetch, capture and media. Fetch and
capture never set one: a 429 or a 503 there is a temporary answer, which the pacer's
escalation already handles. One book, built beside the shared pacer whether or not media
is on.

**Two kinds** (#446). A 429, a 503 or YouTube's rate limit is temporary, so its hold ends by
itself, and lasts longer on a repeat. A bot challenge, a captcha or an Invintus API 403 says
"not you", so its hold waits for an operator.

Its own module so the fetch path reads holds without importing the media fetcher. A hold
is keyed by the host a request names, as pacing is, so a redirect fetch's driver follows
onto a held host is not caught (docs/POLITENESS.md).
"""

import json
import os
import re
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path

from src.core.logging import get_logger

logger = get_logger(__name__)

# YouTube's names, less any ``www.``. One origin, so one hold (#384).
YOUTUBE_HOSTS = frozenset({"youtube.com", "m.youtube.com", "youtu.be"})
YOUTUBE_HOLD_HOST = "www.youtube.com"

# DNS characters only: anything else never names a file here.
_FILE_NAME = re.compile(r"[a-z0-9-][a-z0-9.-]{0,252}\Z")
_DETAIL_CHARS = 300

# A timed hold (#446): the longest of an hour, the origin's ``Retry-After`` and, on a repeat,
# twice the last hold; never over a day. The operator's numbers, so constants. An hour even
# for a smaller header: an origin that always sends ``Retry-After: 5`` must not turn "stop"
# into "ask again in five seconds".
FIRST_HOLD = timedelta(hours=1)
MAX_HOLD = timedelta(hours=24)
# A refusal this soon after the last hold's end is a repeat; later, it starts again.
REPEAT_WINDOW = timedelta(hours=24)


def _normal(host: str) -> str:
    """Lowercase, without the root dot: ``example.org.`` is the same server."""
    return host.lower().rstrip(".")


def _stamp(when: datetime) -> str:
    return when.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def _instant(value: object) -> datetime | None:
    """A time with a zone, in UTC, or ``None`` for anything else a file might carry."""
    if not isinstance(value, str):
        return None
    try:
        when = datetime.fromisoformat(value)
        return None if when.tzinfo is None else when.astimezone(UTC)
    except (ValueError, OverflowError):
        # OverflowError: a hand-written year 9999 in a zone west of UTC.
        return None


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
    """A held host: what stopped it, when, and until when."""

    host: str
    status: int
    held_at: str
    detail: str
    # ``None``: until an operator removes the file.
    expires_at: datetime | None = None

    @property
    def held_until(self) -> str | None:
        """``expires_at`` as the journal and the file spell it."""
        return None if self.expires_at is None else _stamp(self.expires_at)

    @property
    def refusal(self) -> str:
        """Why a request to this host is refused, for the fact's ``detail`` and the journal."""
        # A YouTube challenge has no status (#384): its detail says what held it.
        why = f"HTTP {self.status}" if self.status else (self.detail or "no reason recorded")
        if self.expires_at is not None:
            return f"{self.host} is held until {self.held_until} ({why}); ask again after that"
        return (
            f"{self.host} is held since {self.held_at or 'an earlier refusal'} "
            f"({why}); an operator clears it"
        )


class HoldBook:
    """The held hosts, one file each, so a hold outlives a restart.

    Written only by media; removed only by an operator (``rm <dir>/<host>``). Read on every
    request, so a cleared or ended hold takes effect on the next one without a restart.

    **A file is not proof of a hold** (#446): an ended one stays, because it is what makes
    the next refusal a repeat. Its ``expires_at`` says.
    """

    def __init__(
        self, directory: Path, *, clock: Callable[[], datetime] = lambda: datetime.now(UTC)
    ) -> None:
        self._directory = directory
        self._clock = clock

    def file_for(self, host: str) -> Path:
        """The file that holds ``host``; ``ValueError`` for a name no file could carry."""
        key = hold_key(host)
        if not _FILE_NAME.match(key):
            raise ValueError(f"not a host name: {host!r}")
        return self._directory / key

    def held(self, host: str) -> Hold | None:
        """``host``'s hold in force, or ``None``.

        **Only "no such file" and a readable end that has passed mean not held.** Any other
        ``OSError`` is raised: a hold that can't be read must not read as permission to ask.
        """
        hold = self._read(host)
        if hold is None or (hold.expires_at is not None and hold.expires_at <= self._clock()):
            return None
        return hold

    def _read(self, host: str) -> Hold | None:
        """What ``host``'s file says, ended or not."""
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
                expires_at=_instant(data.get("expires_at")),
            )
        except (ValueError, TypeError, AttributeError):
            # A file an operator hand-edited still holds the host, UTF-8 or not.
            detail = raw.decode("utf-8", errors="replace")[:_DETAIL_CHARS]
            return Hold(host=path.name, status=0, held_at="", detail=detail)

    def hold(
        self,
        host: str,
        *,
        status: int,
        detail: str,
        temporary: bool = False,
        retry_after_seconds: float | None = None,
    ) -> Hold:
        """Hold ``host``, and return the hold now in force.

        ``temporary`` ends by itself (#446); otherwise an operator clears it. A temporary
        refusal never replaces an operator's hold, and while a timed one still runs it is the
        same event seen twice: the later end wins and nothing doubles.
        """
        path = self.file_for(host)
        now = self._clock()
        held_at, expires_at = _stamp(now), None
        if temporary:
            last = self._read(host)
            if last is not None and last.expires_at is None:
                return last
            expires_at = now + _duration(last, now, retry_after_seconds)
            if last is not None and last.expires_at is not None and last.expires_at > now:
                held_at, expires_at = last.held_at, max(expires_at, last.expires_at)
        hold = Hold(
            host=path.name,
            status=status,
            held_at=held_at,
            detail=detail[:_DETAIL_CHARS],
            expires_at=expires_at,
        )
        self._write(path, hold)
        return hold

    def _write(self, path: Path, hold: Hold) -> None:
        self._directory.mkdir(parents=True, exist_ok=True)
        record = {
            "host": hold.host,
            "status": hold.status,
            "held_at": hold.held_at,
            "expires_at": hold.held_until,
            "detail": hold.detail,
            "clear": f"rm {path}",
        }
        tmp = path.with_name(f".{path.name}.tmp")
        tmp.write_text(json.dumps(record, indent=2) + "\n", encoding="utf-8")
        os.replace(tmp, path)
        extra = {"host": hold.host, "status": hold.status, "hold_file": str(path)}
        if hold.expires_at is None:
            logger.error("held a media host until an operator clears it", extra=extra)
        else:
            # Nothing for an operator to do, so not an error.
            logger.warning(
                "held a media host for a set time", extra={**extra, "expires_at": hold.held_until}
            )


def _duration(last: Hold | None, now: datetime, asked: float | None) -> timedelta:
    """How long a temporary refusal holds, given the last timed hold, ended or not."""
    seconds = max(FIRST_HOLD.total_seconds(), asked or 0.0)
    ended = None if last is None else last.expires_at
    if last is not None and ended is not None and ended <= now and now - ended <= REPEAT_WINDOW:
        seconds = max(seconds, 2 * _length(last))
    # Bounded before it is a timedelta, which a header's number could overflow.
    return timedelta(seconds=min(seconds, MAX_HOLD.total_seconds()))


def _length(hold: Hold) -> float:
    """How long a timed hold ran, in seconds; the first length if its start can't be read."""
    began = _instant(hold.held_at)
    if began is None or hold.expires_at is None:
        return FIRST_HOLD.total_seconds()
    return (hold.expires_at - began).total_seconds()
