"""What ``runtime_paths`` needs beyond the copied test's reach (#438).

``test_deploy_drift.py``, a copy held unedited, reads the units: every script one
runs must count. It does not open those scripts, so one that sources another ran
in production with nothing watching it: ``check_redis_floor.sh`` sources
``rcli.sh``. Since #441 it fails on a script in neither table, but a ``not_run``
entry that names ``rcli.sh``, or all of ``scripts``, would still excuse it. This
holds every script a counted shell script sources to counting too. A sourced
script that counts is read in its turn, so a chain is covered. A script that
another one runs (``bash x.sh``) or imports is still checked by hand.

It also holds every script our own files run from the live release to counting.
"""

from __future__ import annotations

import re

import pytest

from tests.deploy.test_deploy_drift import ROOT, config, in_directories

#: `. FILE` or `source FILE` where a command can start: a line's start, or after a
#: separator or a keyword, with `command` or `builtin` in front or not. Elsewhere a
#: lone `.` is an argument (`find . -name`).
SOURCES = re.compile(
    r"""(?:^|[;&|(){`]|\b(?:if|then|elif|else|while|until|do)\s|!\s)[ \t]*"""
    r"""(?:(?:command|builtin)[ \t]+)?(?:\.|source)[ \t]+"""
    r"""((?:"(?:\$\([^)\n]*\)|[^"\n])*"|'[^'\n]*'|\$\([^)\n]*\)|[^\s;&|)`"'])+)""",
    flags=re.M,
)


def sourced(text: str) -> list[str]:
    """Each file `text` sources, as written, unquoted; comment lines are dropped."""
    code = re.sub(r"^[ \t]*#.*$", "", text, flags=re.M)
    return [re.sub("[\"']", "", word) for word in SOURCES.findall(code)]


@pytest.mark.parametrize(
    ("line", "want"),
    [
        ('. "${HERE}/rcli.sh"', ["${HERE}/rcli.sh"]),
        ('if ! . "${HERE}/rcli.sh"; then', ["${HERE}/rcli.sh"]),
        ("source scripts/rcli.sh", ["scripts/rcli.sh"]),
        ("  . a.sh; . b.sh && source c.sh", ["a.sh", "b.sh", "c.sh"]),
        ("(. a.sh)", ["a.sh"]),
        ("case $x in y) . a.sh ;; esac", ["a.sh"]),
        ("x=`. a.sh`", ["a.sh"]),
        ("command . a.sh || builtin source b.sh", ["a.sh", "b.sh"]),
        ('. "$(dirname "$0")/a.sh"', ["$(dirname $0)/a.sh"]),
        ('. "$HERE"/a.sh', ["$HERE/a.sh"]),
        ("#   . scripts/rcli.sh", []),
        ("find . -name x", []),
        ('echo "see the source of it"', []),
    ],
)
def test_the_scan_reads_a_source_only_where_a_command_starts(line, want):
    assert sourced(line) == want


def test_every_script_a_runtime_script_sources_counts():
    """A sourced file is matched by name in scripts/, where each of these scripts
    finds its neighbours. One that names no file there fails: the scan can't tell
    what it is, and skipping it would hide the gap this test is for."""
    found = {}
    for script in sorted((ROOT / "scripts").glob("*.sh")):
        if config().counts(f"scripts/{script.name}"):
            for word in sourced(script.read_text()):
                found[f"scripts/{word.rsplit('/', 1)[-1]}"] = f"{script.name}: {word}"
    assert "scripts/rcli.sh" in found, "the scan found nothing"
    unknown = [where for path, where in found.items() if not (ROOT / path).is_file()]
    assert unknown == [], "sourced, but no such file in scripts/"
    assert [path for path in sorted(found) if not config().counts(path)] == []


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
