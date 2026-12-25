#!/usr/bin/env bash
# Run one of the uv-locked lint tools for a pre-commit hook (#368).
#
#   scripts/lint_hook.sh <tool> [args...]     # from the repo root, as pre-commit does
#
# --no-sync: a plain `uv run` reinstalls the editable project, and in a worktree
# whose .venv links the main checkout's that points the shared venv at the worktree.
#
# The check comes before uv because uv makes it worse: with no .venv,
# `uv run --no-sync` creates an empty one and then can't spawn the tool. A venv
# synced before the tool was added is refused the same way.

set -euo pipefail

tool="$1"
if [ ! -x ".venv/bin/${tool}" ]; then
  # Where the venv lives, through a worktree's symlink. -m: it may not exist.
  owner="$(dirname "$(realpath -m .venv)")"
  echo "lint_hook: no ${tool} in .venv, so this commit can't be linted. Sync it, then commit again:" >&2
  echo "  cd ${owner} && bash scripts/co-pypi.sh uv sync --frozen" >&2
  exit 1
fi
exec uv run --no-sync "$@"
