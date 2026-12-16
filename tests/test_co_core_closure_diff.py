"""#136's result, reproduced by the shared closure diff on real co-core wheels.

``scripts/co_pypi_closure_diff.py`` is deploying-releases' copy (#341), and its own
walk is tested by ``tests/test_co_pypi_closure_diff.py``, an installed copy too. What
only this repo can check is a real result: #136's diff of 0.36.0 against 0.37.0,
which Replicator's own diff (#145, retired by #341) reproduced first. The wheels come
from the directory ``REPLICATOR_TEST_CLOSURE_WHEELS`` names, filled by
``scripts/co_pypi_wheels.py`` under the wrapper, and the test skips without them,
in CI too.
"""

import os
from pathlib import Path

import pytest

from scripts.co_pypi_closure_diff import closure, load_wheels, root_imports, verdict

REPO_ROOT = Path(__file__).resolve().parents[1]
_REAL = ["co-core", "co-core-aio", "co-core-sync"]
_REAL_DIR = Path(os.environ.get("REPLICATOR_TEST_CLOSURE_WHEELS") or "/nonexistent")
_REAL_WHEELS = [
    _REAL_DIR / f"{p.replace('-', '_')}-{v}-py3-none-any.whl"
    for p in _REAL
    for v in ("0.36.0", "0.37.0")
]


@pytest.mark.skipif(
    not all(w.exists() for w in _REAL_WHEELS),
    reason="REPLICATOR_TEST_CLOSURE_WHEELS has no 0.36.0/0.37.0 wheels"
    " (scripts/co_pypi_wheels.py --version 0.36.0 --version 0.37.0, under co-pypi.sh)",
)
def test_reproduces_136_for_0_36_to_0_37():
    """#136's result: 57 files at each version, six not identical.

    Seeds from the live ``src/`` and ``scripts/``, so a change to Replicator's
    co-core imports can move the 57. Re-measure then; that's the signal.
    """
    seeds = root_imports([REPO_ROOT / "src", REPO_ROOT / "scripts"])
    old = load_wheels(_REAL_DIR, _REAL, "0.36.0")
    new = load_wheels(_REAL_DIR, _REAL, "0.37.0")
    old_c = closure(old.files, old.tops, seeds)
    new_c = closure(new.files, new.tops, seeds)
    assert (len(old_c.files), len(new_c.files)) == (57, 57)
    verdicts = {
        f: verdict(
            old.files.get(f) if f in old_c.files else None,
            new.files.get(f) if f in new_c.files else None,
        )
        for f in old_c.files | new_c.files
    }
    assert {f: v for f, v in verdicts.items() if v != "identical"} == {
        "co_core/__init__.py": "version-only",
        "co_core_aio/__init__.py": "version-only",
        "co_core_sync/__init__.py": "version-only",
        "co_core/pure/adapters/bus/envelope.py": "changed",
        "co_core/pure/adapters/bus/streams.py": "changed",
        "co_core/pure/models/changes.py": "changed",
    }
