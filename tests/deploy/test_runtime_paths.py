"""What ``runtime_paths`` needs beyond the copied test's reach (#441).

``test_deploy_drift.py``, a copy held unedited, reads the units and every script a
counted one sources. It can't see a script that a person or patching-hosts runs from
the live release, so this holds each of those to counting.
"""

from __future__ import annotations

import re

from tests.deploy.test_deploy_drift import ROOT, config, in_directories

#: `cd /srv/replicator/live && … -m scripts.NAME`, over lines a backslash continues.
FROM_LIVE = re.compile(
    r"cd /srv/replicator/live && (?:[^\n]*\\\n)*?[^\n]*?-m scripts\.(\w+)",
)


def test_every_script_run_by_hand_from_the_live_release_counts():
    """No unit names a script the operator or patching-hosts runs from the release, so
    `not_run` could excuse one (#441). The command that runs it is written down: in a
    doc, the script's own docstring or patching-hosts' knob. docs/plans/ is history."""
    paths = [ROOT / p for p in in_directories() if not p.startswith(("docs/plans/", "tests/"))]
    paths += ROOT.glob("*.md")
    texts = [p.read_text(errors="replace") for p in paths if p.is_file()]
    found = {f"scripts/{name}.py" for text in texts for name in FROM_LIVE.findall(text)}
    assert "scripts/inflight.py" in found, "the scan found nothing"
    assert [path for path in sorted(found) if not config().counts(path)] == []
