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
