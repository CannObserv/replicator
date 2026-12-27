"""What ``runtime_paths`` needs beyond the copied test's reach (#438).

``test_deploy_drift.py``, a copy held unedited, reads the units: every script one
runs must count. It does not open those scripts, so one that sources another ran
in production with nothing watching it: ``check_redis_floor.sh`` sources
``rcli.sh``. Since #441 it fails on a script in neither table, but a ``not_run``
entry that names ``rcli.sh``, or all of ``scripts``, would still excuse it. This
holds every script a counted shell script sources to counting too. A sourced
script that counts is read in its turn, so a chain is covered. A script that
another one runs (``bash x.sh``) or imports is still checked by hand.
"""

from __future__ import annotations

import re

import pytest

from tests.deploy.test_deploy_drift import ROOT, config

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
