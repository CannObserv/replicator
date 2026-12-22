"""The committed patching-hosts knob, read by the vendored reader (#267).

``.skills/patching-hosts`` is parsed only by ``skills-vendor``'s
``read-knob.sh``, and a line that reader can't parse is a finding that makes
the host **report-only**: the weekly patching run then plans nothing, and says
so only in its own output. A knob edit or a submodule bump that breaks the
grammar would otherwise reach ``main`` silently. The ``report`` line is the
case that motivated this: an older reader calls it malformed (#267's brief).

Every finding fails it, an expired ``exception`` included, as upstream's knob
reference asks of a repo that tests its knob: the day an exception passes its
review-by date this fails until the line is renewed or removed, so the knob's
``exception`` dates are the calendar to watch. The one exemption is upstream's
too: ``soak-ended``, which only a ``disabled:`` or ``removed:`` prune stage
raises, is the prompt for the next stage, not a fault.
"""

import json
import subprocess
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
KNOB = ROOT / ".skills" / "patching-hosts"
READ_KNOB = (
    ROOT
    / "skills-vendor"
    / "gregoryfoster-skills"
    / "skills"
    / "patching-hosts"
    / "scripts"
    / "read-knob.sh"
)
HOST = "co-replicator"


def _read_knob(knob: Path = KNOB) -> dict:
    assert READ_KNOB.exists(), (
        "skills-vendor/ is not checked out: `git submodule update --init`, "
        "or `submodules: true` on the CI job's actions/checkout (#27)"
    )
    out = subprocess.run(
        ["bash", str(READ_KNOB), "--config", str(knob), "--host", HOST],
        capture_output=True,
        text=True,
        check=False,
        timeout=60,
    )
    assert out.returncode == 0, f"read-knob.sh exited {out.returncode}: {out.stderr.strip()}"
    return json.loads(out.stdout)


def test_the_committed_knob_patches_and_reports() -> None:
    knob = _read_knob()
    findings = _blocking(knob["findings"])
    assert findings == [], (
        "the vendored read-knob.sh finds the knob wrong: "
        + "; ".join(f"line {f['line']} {f['kind']}: {f['message']}" for f in findings)
        + ". An expired-exception wants its line renewed (a new review-by date, "
        "with a reason) or removed; a malformed line, which makes the host "
        "report-only, wants the knob fixed or skills-vendor/gregoryfoster-skills "
        "bumped to a reader that knows it"
    )
    assert knob["report_only"] is False, knob["report_only_reasons"]
    assert knob["report"] is not None, "the knob has no report line for this host"
    assert knob["report"]["vm"] == HOST
    assert knob["report"]["url"] == "http://provisioner:9000"
    assert knob["report"]["key_file"] == "/etc/patching-hosts/inventory-key"
    assert knob["report"]["at"] == "11:40"


@pytest.mark.parametrize("weekday", ["Tue", "Fri"])
def test_the_cycle_days_window_fits_the_operators_cycle(weekday: str) -> None:
    """Provisioner's operator plans this host on a cycle day only in a window it can fit.

    The cycles are Tuesday's (#271) and, from 2026-12-25, Friday's (#367).
    Each launches at 12:00 UTC, fixed in UTC since 2026-12-08 (#277; before
    that, 03:00 Pacific), and counts a window only if it opens at or after the
    launch and closes within 24 hours of it; one that fits is enough. The
    ``00:00-23:59`` that the other days carry opens before it, so the cycle
    would leave this host out with ``no window this day``.
    """
    windows = [w for w in _read_knob()["window"] if w["weekday"] == weekday and w["date"] is None]
    assert any(_fits(w, _LAUNCH) for w in windows), (
        f"no {weekday} window fits the operator's cycle, which plans a window only if it "
        "opens at or after the 12:00Z launch (#277) and closes within 24 h of it (#271, #367): "
        + (", ".join(f"line {w['line']} {w['start']}-{w['end']}" for w in windows) or "none")
    )


_LAUNCH = 12 * 60  # the cycle's launch in UTC minutes, fixed in UTC since 2026-12-08 (#277)


def _minutes(hhmm: str) -> int:
    hours, minutes = hhmm.split(":")
    return int(hours) * 60 + int(minutes)


def _fits(window: dict, launch: int) -> bool:
    """The operator's rule: open at or after the launch, close within 24 h of it."""
    start = _minutes(window["start"])
    end = _minutes(window["end"]) + (24 * 60 if window["wraps"] else 0)
    return launch <= start and end <= launch + 24 * 60


def test_a_window_opening_before_the_launch_misses_the_cycle(tmp_path: Path) -> None:
    """Opening at 11:30 fit the 03:00 Pacific launch; since #277 it misses 12:00Z."""
    window = _read_knob(_knob_with(tmp_path, "window Tue 11:30-23:59"))["window"][0]
    assert not _fits(window, _LAUNCH)


def test_the_tuesday_rule_is_the_operators(tmp_path: Path) -> None:
    """``_fits`` admits a wrapping window inside 24 h, refuses one past it or opening early."""
    late_wrap, long_wrap, early = (
        _read_knob(_knob_with(tmp_path, line))["window"][0]
        for line in ("window Tue 14:00-02:00", "window Tue 14:00-12:00", "window Tue 10:30-23:59")
    )
    assert _fits(late_wrap, _LAUNCH)
    assert not _fits(long_wrap, 10 * 60)
    assert _fits(early, 10 * 60) and not _fits(early, 11 * 60)


def _blocking(findings: list[dict]) -> list[dict]:
    """The findings that fail the guard: all but an ended prune soak."""
    return [f for f in findings if f["kind"] != "soak-ended"]


def _knob_with(tmp_path: Path, line: str) -> Path:
    """A one-line scratch knob: the committed one's own dates can't leak in."""
    knob = tmp_path / "patching-hosts"
    knob.write_text(line + "\n")
    return knob


def test_an_ended_prune_soak_is_not_a_failure(tmp_path: Path) -> None:
    """knob.md: a repo that tests its knob allows ``soak-ended`` on a prune stage."""
    knob = _read_knob(_knob_with(tmp_path, "exception disabled:snapd 2026-01-01 soak"))
    assert [f["kind"] for f in knob["findings"]] == ["soak-ended"]
    assert _blocking(knob["findings"]) == []


def test_an_expired_exception_still_fails(tmp_path: Path) -> None:
    knob = _read_knob(_knob_with(tmp_path, "exception keep:snapd 2026-01-01 lapsed"))
    assert [f["kind"] for f in _blocking(knob["findings"])] == ["expired-exception"]
