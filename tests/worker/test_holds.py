"""The held hosts (#362, #384), read by every path that asks an origin for something (#390).

The book alone. What each path does with a hold: ``test_held_hosts.py`` for fetch, browser
fetch and capture, ``test_media_fetch.py`` and ``test_media_youtube.py`` for media.
"""

import json

import pytest

from src.worker.holds import HoldBook, is_invintus

YOUTUBE_NAMES = ["www.youtube.com", "youtube.com", "m.youtube.com", "youtu.be"]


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
