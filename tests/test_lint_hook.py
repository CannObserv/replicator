"""`scripts/lint_hook.sh` refuses before uv runs when the venv lacks the tool (#368).

Without the check, `uv run --no-sync` in a checkout with no `.venv` creates an
empty one, then fails with a bare `Failed to spawn`: the commit is blocked with no
hint, and the empty directory is in the way of the symlink a worktree links there.
"""

import os
import subprocess
from pathlib import Path

import pytest

SCRIPT = Path(__file__).resolve().parents[1] / "scripts" / "lint_hook.sh"
SYNC = "bash scripts/co-pypi.sh uv sync --frozen"


@pytest.fixture
def checkout(tmp_path):
    (tmp_path / "checkout").mkdir()
    return tmp_path / "checkout"


@pytest.fixture
def run(tmp_path, checkout):
    """Run the hook in `checkout`, with a `uv` that prints its argv and exits 7."""
    fake_bin = tmp_path / "bin"
    fake_bin.mkdir()
    uv = fake_bin / "uv"
    uv.write_text('#!/bin/sh\nprintf "%s\\n" "$@"\nexit 7\n')
    uv.chmod(0o755)

    def _run(*args):
        return subprocess.run(
            ["bash", SCRIPT, *args],
            cwd=checkout,
            env={**os.environ, "PATH": f"{fake_bin}:{os.environ['PATH']}"},
            capture_output=True,
            text=True,
        )

    return _run


def _install(venv, tool):
    (venv / "bin").mkdir(parents=True)
    (venv / "bin" / tool).touch(mode=0o755)


def test_no_venv_is_refused_and_none_is_created(run, checkout):
    result = run("ruff", "check")
    assert result.returncode == 1
    assert f"cd {checkout} && {SYNC}" in result.stderr
    assert "rm .venv" not in result.stderr
    assert result.stdout == ""  # uv never ran
    assert not (checkout / ".venv").exists()


def test_a_venv_older_than_the_tool_is_refused(run, checkout):
    _install(checkout / ".venv", "ruff")
    result = run("shellcheck", "a.sh")
    assert result.returncode == 1
    assert "shellcheck" in result.stderr
    assert result.stdout == ""


def test_a_linked_venv_is_synced_where_it_lives(run, checkout, tmp_path):
    """Synced from the worktree, the shared venv's editable install would name it."""
    primary = tmp_path / "primary"
    _install(primary / ".venv", "ruff")
    (checkout / ".venv").symlink_to(primary / ".venv")
    result = run("shellcheck")
    assert result.returncode == 1
    assert f"cd {primary} && {SYNC}" in result.stderr
    # A branch that adds the tool: the primary's lock lacks it, so syncing there loops.
    assert f"cd {checkout} && rm .venv && {SYNC}" in result.stderr


def test_the_tool_runs_unsynced_and_its_exit_code_is_the_hooks(run, checkout):
    _install(checkout / ".venv", "ruff")
    result = run("ruff", "check", "a file.py")
    assert result.stdout.splitlines() == ["run", "--no-sync", "ruff", "check", "a file.py"]
    assert result.returncode == 7
