"""The committed patching-hosts knob, read by the vendored reader (#267).

``.skills/patching-hosts`` is parsed only by ``skills-vendor``'s
``read-knob.sh``, and a line that reader can't parse is a finding that makes
the host **report-only**: the weekly patching run then plans nothing, and says
so only in its own output. A knob edit or a submodule bump that breaks the
grammar would otherwise reach ``main`` silently. The ``report`` line is the
case that motivated this: an older reader calls it malformed (#267's brief).

``findings == []`` is deliberate, an expired ``exception`` included: upstream's
knob reference says a repo that tests its knob keeps every finding red, so the
day an exception passes its review-by date this fails until the knob is renewed
or the line removed. The knob's ``exception`` dates are the calendar to watch.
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


def _read_knob() -> dict:
    assert READ_KNOB.exists(), (
        "skills-vendor/ is not checked out: `git submodule update --init`, "
        "or `submodules: true` on the CI job's actions/checkout (#27)"
    )
    out = subprocess.run(
        ["bash", str(READ_KNOB), "--config", str(KNOB), "--host", HOST],
        capture_output=True,
        text=True,
        check=True,
        timeout=60,
    )
    return json.loads(out.stdout)


def test_the_committed_knob_patches_and_reports() -> None:
    knob = _read_knob()
    findings = knob["findings"]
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
