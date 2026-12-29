"""The held hosts (#362, #384), read by every path that asks an origin for something (#390).

The book alone. What each path does with a hold: ``test_held_hosts.py`` for fetch, browser
fetch and capture, ``test_media_fetch.py`` and ``test_media_youtube.py`` for media.
"""

import json
from datetime import UTC, datetime, timedelta

import pytest

from src.worker.holds import HoldBook, is_invintus

YOUTUBE_NAMES = ["www.youtube.com", "youtube.com", "m.youtube.com", "youtu.be"]

HOST = "m-download.invintus.com"
HOUR = 3600.0


class WallClock:
    """The book's clock: UTC, moved by hand."""

    def __init__(self) -> None:
        self.now = datetime(2027, 1, 4, 12, 0, tzinfo=UTC)

    def __call__(self) -> datetime:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += timedelta(seconds=seconds)


@pytest.fixture
def wall():
    return WallClock()


@pytest.fixture
def book(tmp_path, wall):
    return HoldBook(tmp_path, clock=wall)


def _refuse(book, retry_after_seconds=None, *, status=429):
    return book.hold(
        HOST, status=status, detail="x", temporary=True, retry_after_seconds=retry_after_seconds
    )


def _length(book, wall) -> float:
    """How long the hold in force has left, in seconds."""
    return (book.held(HOST).expires_at - wall()).total_seconds()


def test_a_hold_outlives_the_book_that_wrote_it(tmp_path):
    HoldBook(tmp_path).hold("api.v3.invintus.com", status=429, detail="first refusal")

    held = HoldBook(tmp_path).held("api.v3.invintus.com")

    assert held is not None
    assert held.status == 429
    assert "first refusal" in held.detail


def test_an_operator_clears_a_hold_by_removing_its_file(tmp_path):
    book = HoldBook(tmp_path)
    book.hold("m-download.invintus.com", status=503, detail="x")

    (tmp_path / "m-download.invintus.com").unlink()

    assert book.held("m-download.invintus.com") is None


def test_a_host_never_held_is_not_held(tmp_path):
    """A missing directory too: no hold was ever written, as on a host with media off."""
    assert HoldBook(tmp_path / "missing").held("example.org") is None


@pytest.mark.parametrize("asked", [*YOUTUBE_NAMES, "WWW.YouTube.com", "www.youtu.be"])
@pytest.mark.parametrize("held_as", YOUTUBE_NAMES)
def test_one_youtube_hold_covers_every_name_and_is_one_file(tmp_path, held_as, asked):
    HoldBook(tmp_path).hold(held_as, status=0, detail="a bot challenge")

    held = HoldBook(tmp_path).held(asked)

    assert held is not None and held.host == "www.youtube.com"
    assert [p.name for p in tmp_path.iterdir()] == ["www.youtube.com"]


@pytest.mark.parametrize("host", ["notyoutube.com", "youtube.com.evil.test", "music.youtube.com"])
def test_a_host_outside_the_youtube_names_does_not_share_their_hold(tmp_path, host):
    """``music.`` is a known limit (the design), not an oversight: only the four are one key."""
    HoldBook(tmp_path).hold("www.youtube.com", status=0, detail="x")

    assert HoldBook(tmp_path).held(host) is None


@pytest.mark.parametrize("host", ["www.youtube.com.", "youtu.be.", "m-download.invintus.com."])
def test_a_trailing_dot_names_the_same_host(tmp_path, host):
    """An absolute DNS name resolves to the same server, so it can't dodge the hold."""
    HoldBook(tmp_path).hold(host.rstrip("."), status=429, detail="x")

    assert HoldBook(tmp_path).held(host) is not None


@pytest.mark.parametrize("content", [b"", b"held by hand", b"\xff\xfe not utf-8", b"[]", b"7"])
def test_whatever_an_operator_wrote_in_the_file_still_holds(tmp_path, content):
    (tmp_path / "example.org").write_bytes(content)

    held = HoldBook(tmp_path).held("example.org")

    assert held is not None
    assert held.status == 0


@pytest.mark.parametrize("host", ["", "../etc/passwd", ".hidden", "a_b.example.org", "::1"])
def test_a_name_no_file_could_carry_is_not_held(tmp_path, host):
    assert HoldBook(tmp_path).held(host) is None


def test_a_hold_that_cannot_be_read_raises_rather_than_reading_as_not_held(tmp_path):
    """Only "no such file" means not held. Here the holds path is a file, not a directory:
    an error root can't read past either, unlike a mode."""
    not_a_directory = tmp_path / "holds"
    not_a_directory.write_text("")

    with pytest.raises(OSError):
        HoldBook(not_a_directory).held("example.org")


def test_the_file_names_the_command_that_clears_it(tmp_path):
    book = HoldBook(tmp_path)
    book.hold("youtu.be", status=0, detail="x")

    record = json.loads((tmp_path / "www.youtube.com").read_text())
    assert record["host"] == "www.youtube.com"
    assert record["clear"] == f"rm {tmp_path / 'www.youtube.com'}"
    assert book.file_for("youtube.com") == tmp_path / "www.youtube.com"


@pytest.mark.parametrize(
    ("status", "detail", "why"),
    [(429, "x", "(HTTP 429)"), (0, "not a bot", "(not a bot)"), (0, "", "(no reason recorded)")],
)
def test_a_hold_says_what_set_it(tmp_path, status, detail, why):
    HoldBook(tmp_path).hold("example.org", status=status, detail=detail)

    refusal = HoldBook(tmp_path).held("example.org").refusal

    assert refusal.startswith("example.org is held since ")
    assert why in refusal
    assert "an operator clears it" in refusal


@pytest.mark.parametrize(
    ("host", "expected"),
    [
        ("invintus.com", True),
        ("m-download.invintus.com", True),
        ("API.v3.Invintus.com", True),
        ("api.v3.invintus.com.", True),
        ("notinvintus.com", False),
        ("invintus.com.evil.test", False),
        ("", False),
        (None, False),
    ],
)
def test_which_hosts_are_invintus(host, expected):
    assert is_invintus(host) is expected


# --------------------------------------------------------------------------- timed holds (#446)


def test_a_temporary_hold_ends_by_itself(book, wall):
    _refuse(book)

    wall.advance(HOUR - 1)
    assert book.held(HOST) is not None
    wall.advance(1)
    assert book.held(HOST) is None


def test_a_timed_hold_survives_a_restart_and_still_ends(tmp_path, book, wall):
    _refuse(book)

    after_restart = HoldBook(tmp_path, clock=wall)

    assert after_restart.held(HOST) == book.held(HOST)
    wall.advance(HOUR)
    assert after_restart.held(HOST) is None


def test_any_other_hold_waits_for_an_operator_however_long(book, wall):
    book.hold(HOST, status=403, detail="x")

    wall.advance(1000 * 24 * HOUR)

    assert book.held(HOST).expires_at is None


@pytest.mark.parametrize(
    ("retry_after", "expected"),
    [
        (None, HOUR),
        (5.0, HOUR),
        (-30.0, HOUR),
        (3 * HOUR, 3 * HOUR),
        (7 * 24 * HOUR, 24 * HOUR),
        (float("inf"), 24 * HOUR),
    ],
)
def test_a_hold_lasts_an_hour_or_the_origins_time_up_to_a_day(book, wall, retry_after, expected):
    """A small header never shortens it: "stop" is the rule being kept."""
    _refuse(book, retry_after)

    assert _length(book, wall) == expected


def test_each_repeat_doubles_the_last_hold_up_to_a_day(book, wall):
    lengths = []
    for _ in range(7):
        _refuse(book)
        lengths.append(_length(book, wall) / HOUR)
        wall.advance(lengths[-1] * HOUR + 60)

    assert lengths == [1, 2, 4, 8, 16, 24, 24]


def test_a_repeat_after_a_restart_still_doubles(tmp_path, book, wall):
    _refuse(book)
    wall.advance(HOUR)

    after_restart = HoldBook(tmp_path, clock=wall)
    _refuse(after_restart)

    assert _length(after_restart, wall) == 2 * HOUR


def test_a_repeat_whose_origin_asks_for_longer_gets_longer(book, wall):
    _refuse(book)
    wall.advance(HOUR)

    _refuse(book, 5 * HOUR)

    assert _length(book, wall) == 5 * HOUR


@pytest.mark.parametrize(("quiet", "expected"), [(24 * HOUR, 2 * HOUR), (24 * HOUR + 1, HOUR)])
def test_a_refusal_a_day_after_the_last_hold_ended_starts_again(book, wall, quiet, expected):
    _refuse(book)
    wall.advance(HOUR + quiet)

    _refuse(book)

    assert _length(book, wall) == expected


def test_a_second_refusal_during_a_live_hold_is_not_a_repeat(book, wall):
    """Two commands in flight are refused together: one event, so nothing doubles."""
    _refuse(book)
    first = book.held(HOST)
    wall.advance(2)

    _refuse(book)

    assert _length(book, wall) == HOUR
    assert book.held(HOST).held_at == first.held_at


def test_a_second_refusal_during_a_live_hold_never_ends_it_sooner(book, wall):
    _refuse(book, 5 * HOUR)
    wall.advance(2)

    _refuse(book)

    assert _length(book, wall) == 5 * HOUR - 2


def test_a_timed_hold_never_replaces_an_operators(book, wall):
    """A 429 landing after an API 403 must not turn that hold into one that ends."""
    book.hold(HOST, status=403, detail="the API said no")

    in_force = _refuse(book)

    assert in_force.expires_at is None
    assert (book.held(HOST).status, book.held(HOST).detail) == (403, "the API said no")
    wall.advance(48 * HOUR)
    assert book.held(HOST) is not None


def test_an_operators_hold_replaces_a_timed_one(book, wall):
    _refuse(book)

    book.hold(HOST, status=403, detail="x")

    wall.advance(48 * HOUR)
    assert book.held(HOST).status == 403


def test_removing_a_timed_holds_file_clears_it_and_forgets_the_count(book, wall):
    _refuse(book)
    book.file_for(HOST).unlink()

    assert book.held(HOST) is None
    _refuse(book)
    assert _length(book, wall) == HOUR


@pytest.mark.parametrize(
    "expires_at",
    # The last has a zone, and no UTC equivalent a datetime can carry.
    [None, "", "soon", 7, "2027-01-04T13:00:00", ["x"], "9999-12-31T23:59:59-08:00"],
)
def test_an_expiry_that_is_not_a_time_with_a_zone_means_an_operator_clears_it(
    book, wall, expires_at
):
    """An old, hand-written or damaged file goes on meaning what it always did."""
    book.file_for(HOST).write_text(json.dumps({"status": 429, "expires_at": expires_at}))

    wall.advance(1000 * 24 * HOUR)

    assert book.held(HOST).expires_at is None
    assert "an operator clears it" in book.held(HOST).refusal
    assert _refuse(book).expires_at is None


def test_an_expired_file_with_no_readable_start_still_counts_as_the_last_hold(book, wall):
    ended = wall().isoformat()
    book.file_for(HOST).write_text(json.dumps({"held_at": "?", "expires_at": ended}))

    _refuse(book)

    assert _length(book, wall) == 2 * HOUR


def test_a_timed_refusal_says_when_to_ask_again(book):
    refusal = _refuse(book, status=503).refusal

    assert refusal == (
        f"{HOST} is held until 2027-01-04T13:00:00.000000Z (HTTP 503); ask again after that"
    )


def test_a_timed_hold_is_a_warning_with_its_end_and_an_operators_is_an_error(book, caplog):
    with caplog.at_level("WARNING"):
        _refuse(book)
        book.hold(HOST, status=403, detail="x")

    timed, operators = caplog.records
    assert (timed.levelname, timed.message) == ("WARNING", "held a media host for a set time")
    assert timed.expires_at == "2027-01-04T13:00:00.000000Z"
    assert operators.levelname == "ERROR"
    assert operators.message == "held a media host until an operator clears it"
