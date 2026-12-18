"""Every commit that lands on `main` must keep its own CI run, and the suites the
default selection leaves out must keep running in it: the one integration file
that needs no external broker (#83) and the browser suite (#138), each pinned
with the guards that keep its job from going green unrun.

A concurrency group holds **at most one pending run**, and that queue depth is
not what `cancel-in-progress` controls: with the flag false GitHub still evicts
the *pending* member of a group when a third run queues behind an in-progress
one. So a group keyed on the branch — `github.ref` is `refs/heads/main` for
every push — silently drops the middle commit of any burst of three, leaving a
commit on the protected branch with no signal at all.

Keying the group on `github.sha` for pushes puts each `main` run alone in its
group, so nothing can evict it. The pull-request half must not change: on a
`pull_request` event `github.head_ref` is non-empty, so PR runs still share one
group per branch and still collapse under `cancel-in-progress: true`.

Enforced here because the failure is invisible in the workflow file — it reads
like a correct expression, and the comment above it originally claimed an intent
`cancel-in-progress` cannot deliver on its own (#44).
"""

import os
import re
import subprocess

import pytest

from tests.ci.test_workflow_pins import CI, _jobs


def _concurrency() -> dict[str, str]:
    """The top-level ``concurrency:`` mapping, values left uninterpolated.

    Parsed as text rather than YAML: ``tests/test_deploy.py`` sets the
    precedent for asserting against a config file the same way the tool that
    reads it would see the raw string.
    """
    block = re.search(
        r"^concurrency:\n((?:[ \t]+\S.*\n)+)",
        CI.read_text(encoding="utf-8"),
        flags=re.MULTILINE,
    )
    assert block, f"no top-level concurrency block in {CI.name}"

    entries = {}
    for line in block.group(1).splitlines():
        key, _, value = line.strip().partition(":")
        entries[key] = value.strip()
    return entries


def test_the_concurrency_group_is_unique_per_commit_on_main():
    """`github.sha`, never `github.ref` — a branch-keyed group has one pending slot."""
    group = _concurrency()["group"]

    assert "github.sha" in group, (
        f"concurrency group must key pushes on github.sha, got {group!r} — a group "
        "holds one pending run, so a burst of main pushes evicts the middle one (#44)"
    )
    assert not re.search(r"github\.ref\b", group), (
        f"concurrency group still keys on github.ref: {group!r} — every push to main "
        "shares refs/heads/main, which is the eviction this fix removes (#44)"
    )


def test_pull_request_runs_still_share_a_group_per_branch():
    """The collapsing half is deliberate and must survive the push-side fix."""
    group = _concurrency()["group"]

    assert "github.head_ref" in group, (
        f"concurrency group must fall back through github.head_ref: {group!r} — it is "
        "the only term that makes two runs on one PR branch collide and cancel (#44)"
    )
    assert group.index("github.head_ref") < group.index("github.sha"), (
        f"github.head_ref must be tried before github.sha: {group!r} — the sha is "
        "unique per commit, so leading with it would never collapse a PR's runs"
    )


def test_cancellation_stays_gated_on_pull_request_events():
    """Push runs must never be cancelled; only superseded PR runs are."""
    cancel = _concurrency()["cancel-in-progress"]

    assert "github.event_name == 'pull_request'" in cancel, (
        f"cancel-in-progress must stay gated on the event name, got {cancel!r} — an "
        "unconditional true cancels an in-progress main run mid-verification (#44)"
    )


def _workflow_lines() -> list[str]:
    """Every line of the workflow, every job's, stripped but otherwise raw.

    Text rather than YAML for ``_concurrency``'s reason: asserting against the
    file as the tool that reads it would see is the precedent
    ``tests/test_deploy.py`` set.
    """
    return [line.strip() for line in CI.read_text(encoding="utf-8").splitlines()]


def test_the_broker_oom_suite_runs_in_ci():
    """#83: the one `integration` file that needs no external broker must actually run.

    Every other marked test needs a scratch broker started beside it, which no runner
    has — but ``test_oom_integration.py`` spawns its own ``valkey-server``, so
    nothing but the binary stands between CI and the suite that is the evidence
    behind the capped-broker record in ``docs/CONVENTIONS.md`` and behind
    CannObserv/broker#6 and CannObserv/broker#2.

    Pinned because the failure is silent in both directions: deleting the step
    leaves a green workflow, and the suite's own absence of a signal is the thing
    it would remove.
    """
    lines = _workflow_lines()

    assert any(
        "-m integration" in line and "tests/worker/test_oom_integration.py" in line
        for line in lines
    ), "no CI step runs tests/worker/test_oom_integration.py under -m integration"


def test_a_missing_scratch_broker_fails_ci_rather_than_skipping():
    """A skip here is silent by construction, so the precondition is asserted.

    ``capped_server`` skips when ``valkey-server`` is absent — correct on a
    developer's machine, and in CI it would mean an apt failure produced a green
    job with the whole suite unrun. That is the failure ``docs/TESTING.md``
    already names for the ``gcs`` job, whose answer is this same shape: assert the
    precondition rather than discover it.
    """
    guard = re.search(
        r"if ! command -v valkey-server.*?exit 1",
        CI.read_text(encoding="utf-8"),
        flags=re.DOTALL,
    )

    # The `exit 1` has to be *this* guard's. The workflow holds two other
    # `exit 1`s — the WIF-provider assertions — so a bare "does the file contain
    # exit 1" would pass a guard that only warned.
    assert guard, "nothing in CI fails the job when valkey-server did not resolve"


def test_the_oom_suite_runs_on_the_brokers_engine():
    """#251: the scratch broker is the package the broker runs, not apt's Redis 7.0.15.

    Since broker#85 (2026-11-27) co-broker is Ubuntu's own ``valkey-server`` from
    noble-updates, so CI installs that package by name: both take the same pocket,
    and a version pin would break each time noble-updates moved. Since #256 the
    fixture spawns ``valkey-server`` by that name, so #251's PATH shim (the package
    ships no ``redis-server``) is gone. The guard checks the name resolves to Valkey
    7.2, so nothing else on the image can stand in for the broker's engine.
    """
    text = CI.read_text(encoding="utf-8")

    assert "apt-get install -y --no-install-recommends valkey-server" in text
    assert "apt-get install -y --no-install-recommends redis-server" not in text
    assert "scratch-broker" not in text, "the #251 shim outlived #256"
    assert "v=$(valkey-server --version)" in text
    assert re.search(r'case "\$v" in\s+"Server v=7\.2\."\*\)', text), (
        "the guard must assert the resolved valkey-server is Valkey 7.2"
    )


def test_the_browser_suite_runs_in_ci_inside_a_delegated_scope():
    """#138: `-m browser` is deselected by default, so this job is its only run.

    A delegated scope because the OOM test needs a cgroup the runner owns, and
    the sandbox test needs the AppArmor userns restriction lifted. Either missing
    is a red job (the fixtures fail, never skip), but deleting the step is a green
    workflow with the renderer's confinements unproven.
    """
    text = CI.read_text(encoding="utf-8")

    assert "-m browser" in text, "no CI step runs the browser suite"
    assert "systemd-run --user --scope -q -p Delegate=yes" in text
    assert "kernel.apparmor_restrict_unprivileged_userns=0" in text
    assert "playwright install chromium-headless-shell" in text


def test_the_browser_job_survives_a_broken_third_party_apt_index():
    """CR 24: ``--with-deps`` runs ``apt-get update && apt-get install`` itself, so one
    vendor's Hash Sum mismatch (the redis step's recorded failure) would fail the job.
    The update is tolerant (pinned by ``test_workflow_timeouts.py``'s
    ``test_apt_get_update_stays_non_fatal``), the list comes from the dry run, and
    ``ldd`` decides."""
    text = CI.read_text(encoding="utf-8")

    assert "playwright install --with-deps" not in text
    assert "playwright install-deps --dry-run chromium-headless-shell" in text
    assert "ldd" in text and "not found" in text


def test_the_browser_jobs_ldd_check_fails_when_ldd_does():
    """CR 31: Actions' bash has no pipefail, so ``ldd x | grep`` is green when ldd itself
    fails. Capturing the output first lets ``-e`` stop on a failed ldd."""
    text = CI.read_text(encoding="utf-8")

    assert '$(ldd "$shell")' in text
    assert 'ldd "$shell" |' not in text


def test_a_dry_run_that_failed_is_said_not_read_as_nothing_missing():
    """CR 32: when the dry run's own apt simulation fails it lists no packages, and an
    empty list would skip the install in silence."""
    text = CI.read_text(encoding="utf-8")

    assert "All system dependencies are installed" in text
    assert "Missing system dependencies" in text


def test_the_dependency_install_is_tolerant_so_ldd_decides():
    """CR 33: the list includes upgrades of installed libraries, so one mirror hiccup
    on any of them must not fail a job whose shell ldd would pass."""
    text = CI.read_text(encoding="utf-8")

    assert "apt-get install -y --no-install-recommends $deps \\\n" in text
    assert "the dependency install reported errors" in text


# --- merge-check: a merge commit's tree isn't tested twice (#345) -------------
#
# On a push, `merge-check` runs scripts/ci_tested.sh, init-project-fastapi's
# copy of the tested-tree rule (gregoryfoster/skills#537). When a passing
# pull_request run already tested the merge's tree, every other job skips, and
# deploy core v2 accepts that run after re-reading the same evidence
# (gregoryfoster/skills#776). The core can't read this file, so one job left
# off the gate makes every skipped run "partly skipped", which it refuses.

MERGE_CHECK = "merge-check"
GATED = "${{ !cancelled() && needs.merge-check.outputs.tested != 'true' }}"
CI_TESTED = CI.parents[2] / "scripts" / "ci_tested.sh"


def _rule_step() -> dict:
    steps = [s for s in _jobs()[MERGE_CHECK]["steps"] if s.get("id") == "rule"]
    assert len(steps) == 1, "merge-check has one step with id rule"
    return steps[0]


def test_merge_check_runs_on_push_only_and_reads_no_more_than_it_needs():
    job = _jobs()[MERGE_CHECK]
    assert job["name"] == MERGE_CHECK, "ci_tested.sh and the core key on the name"
    assert job["if"] == "github.event_name == 'push'"
    assert job["permissions"] == {"contents": "read", "actions": "read"}
    assert job["outputs"] == {"tested": "${{ steps.rule.outputs.tested }}"}


def test_merge_check_fetches_the_commit_and_both_its_parents():
    checkout = _jobs()[MERGE_CHECK]["steps"][0]
    assert checkout["uses"].startswith("actions/checkout@")
    assert checkout["with"] == {"fetch-depth": 2}


def test_every_other_job_is_gated_on_merge_check():
    """Negated, with !cancelled(): a skipped (every PR) or failed merge-check runs
    the job, and coordinating-epics' verify-ci.sh reads the form as a skip."""
    ungated = {
        job_id: (job.get("needs"), job.get("if"))
        for job_id, job in _jobs().items()
        if job_id != MERGE_CHECK and (job.get("needs") != MERGE_CHECK or job.get("if") != GATED)
    }
    assert not ungated, f"gate each on needs: {MERGE_CHECK} and if: {GATED}: {ungated}"


def test_the_rule_is_the_copied_script_with_the_jobs_own_token():
    assert CI_TESTED.is_file() and os.access(CI_TESTED, os.X_OK)
    rule = _rule_step()
    assert rule["env"] == {"CI_TESTED_TOKEN": "${{ github.token }}"}
    assert 'bash "$GITHUB_WORKSPACE/scripts/ci_tested.sh" "$GITHUB_SHA"' in rule["run"]


@pytest.mark.parametrize(("code", "tested"), [(0, "true"), (1, "false"), (2, "false")])
def test_the_rule_step_skips_only_on_a_clean_tested(tmp_path, code, tested):
    """Fails open: not tested (1) and no answer (2) both run everything."""
    scripts = tmp_path / "scripts"
    scripts.mkdir()
    (scripts / "ci_tested.sh").write_text(
        f'echo \'{{"id":1,"html_url":"https://example.test/run/1","tree":"t"}}\'\nexit {code}\n',
        encoding="utf-8",
    )
    output = tmp_path / "output"
    output.touch()
    result = subprocess.run(
        ["bash", "-e", "-c", _rule_step()["run"]],
        env={
            **os.environ,
            "GITHUB_WORKSPACE": str(tmp_path),
            "GITHUB_OUTPUT": str(output),
            "GITHUB_SHA": "0" * 40,
        },
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, result.stderr
    assert output.read_text(encoding="utf-8") == f"tested={tested}\n"
    assert ("tested by https://example.test/run/1" in result.stdout) is (code == 0)
