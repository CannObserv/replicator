"""Settings contract: REPLICATOR_-prefixed env, unprefixed BUILD_ID, safe defaults."""

import ast
from pathlib import Path

import pytest
from co_core.pure.adapters.bus.streams import (
    CONTENT_FETCH,
    CONTENT_FETCH_POLICY,
    CONTENT_REPLICATE,
    group_name,
    stream_kind,
)
from pydantic import ValidationError

from src.core import config as config_module
from src.core.config import Settings, get_settings


def test_defaults_match_the_shared_vm(monkeypatch):
    for var in (
        "REPLICATOR_REDIS_URL",
        "REPLICATOR_BLOB_DIR",
        "REPLICATOR_CONSUMER_GROUP",
        "BUILD_ID",
    ):
        monkeypatch.delenv(var, raising=False)

    settings = get_settings()
    assert settings.redis_url == "redis://localhost:6379/0"
    # Absolute, the unit's StateDirectory= (#151): a relative default resolves
    # against the working directory, which is a read-only release.
    assert settings.blob_dir == Path("/var/lib/replicator/blobs")
    # command semantics => exactly one group cluster-wide
    assert settings.consumer_group == "replicator.fetch"
    assert settings.build_id == "dev"


def test_replicator_prefixed_env_overrides(monkeypatch):
    monkeypatch.setenv("REPLICATOR_REDIS_URL", "redis://broker:6379/3")
    monkeypatch.setenv("REPLICATOR_BLOB_DIR", "/tmp/a-dev-run/blobs")

    settings = get_settings()
    assert settings.redis_url == "redis://broker:6379/3"
    assert settings.blob_dir == Path("/tmp/a-dev-run/blobs")


def test_build_id_is_unprefixed(monkeypatch):
    """systemd's ExecStartPre stamps a generic BUILD_ID, not REPLICATOR_BUILD_ID."""
    monkeypatch.setenv("BUILD_ID", "abc1234")
    assert get_settings().build_id == "abc1234"


def _group_field_defaults() -> dict[str, ast.expr]:
    """The ``default=`` expression of each group Field, straight from the source.

    Structural because the property is structural. Comparing the *value* against
    ``group_name(...)`` cannot see the difference between deriving and spelling —
    both sides evaluate to the same string today, so the assertion holds either way
    (CR round 4, verified by reverting the defaults to literals and watching the
    test pass). The AST is where "derived" is actually visible, and this repo
    already reads it that way in ``test_boundaries.py`` and ``test_destinations.py``.
    """
    source = Path(config_module.__file__).read_text()
    settings_class = next(
        node
        for node in ast.parse(source).body
        if isinstance(node, ast.ClassDef) and node.name == "Settings"
    )
    wanted = {
        "consumer_group",
        "replicate_consumer_group",
        "persist_consumer_group",
        "capture_consumer_group",
    }
    defaults: dict[str, ast.expr] = {}
    for node in settings_class.body:
        if not (isinstance(node, ast.AnnAssign) and isinstance(node.target, ast.Name)):
            continue
        if node.target.id not in wanted or not isinstance(node.value, ast.Call):
            continue
        for keyword in node.value.keywords:
            if keyword.arg == "default":
                defaults[node.target.id] = keyword.value
    return defaults


def test_the_group_defaults_are_derived_not_spelled():
    """Both group names are *computed* by co-core's ``group_name``, not written out.

    The convention is co-core's to define — ``<service>.<stream-suffix>``
    (cannobserv#384, v0.13.1) — so spelling the results here is a second copy of a
    rule this repo does not own, free to drift the way the cluster's group naming
    already did once. Deriving them means a convention change arrives with the
    wheel rather than needing to be noticed by a person.

    Asserted against the syntax tree, not the resolved value: see
    ``_group_field_defaults`` for why the obvious value comparison proves nothing.
    """
    defaults = _group_field_defaults()
    assert set(defaults) == {
        "consumer_group",
        "replicate_consumer_group",
        "persist_consumer_group",
        "capture_consumer_group",
    }

    called = {}
    for field, expr in defaults.items():
        assert isinstance(expr, ast.Call), f"{field} spells its group name instead of deriving it"
        # ``unparse`` rather than matching a node shape, so the assertion survives
        # ``group_name(...)`` and ``streams.group_name(...)`` alike — the import
        # style is not the property under test.
        called[field] = ast.unparse(expr)

    assert called == {
        "consumer_group": "streams.group_name(streams.CONTENT_FETCH, SERVICE_NAME)",
        "replicate_consumer_group": "streams.group_name(streams.CONTENT_REPLICATE, SERVICE_NAME)",
        "persist_consumer_group": "streams.group_name(streams.CONTENT_PERSIST, SERVICE_NAME)",
        "capture_consumer_group": "streams.group_name(streams.CONTENT_CAPTURE, SERVICE_NAME)",
    }


def test_the_derived_groups_are_the_ones_live_on_the_broker(monkeypatch):
    """And what they derive *to* is what the broker already has.

    The companion to the structural test above, and a separate property: that one
    says the names are computed, this one says the computation still yields
    ``replicator.fetch`` / ``replicator.replicate`` — audited on the broker
    2026-09-01 (#384). A co-core release that changed the convention fails here
    rather than at ``ensure_group``, where the symptom is a *new empty group*
    beside the real one and a worker reading a stream nothing delivers to.
    """
    for var in (
        "REPLICATOR_CONSUMER_GROUP",
        "REPLICATOR_REPLICATE_CONSUMER_GROUP",
        "REPLICATOR_PERSIST_CONSUMER_GROUP",
    ):
        monkeypatch.delenv(var, raising=False)

    settings = get_settings()
    assert (settings.consumer_group, settings.replicate_consumer_group) == (
        "replicator.fetch",
        "replicator.replicate",
    )
    # Not yet on the broker: broker#64 provisions it. cannobserv#493 names it.
    assert settings.persist_consumer_group == "replicator.persist"


def test_the_policy_stream_takes_no_group():
    """`content.fetch-policy` is config/state — groupless, and now machine-checkable.

    Replicator reads it with no group, no ack and no DLQ. That was a rule stated in
    prose and enforced only by `policy.py` doing the right thing; since v0.13.1 the
    taxonomy is queryable, so the rule can be asserted against co-core's own
    classification rather than restated here.
    """
    assert stream_kind(CONTENT_FETCH_POLICY) == "config_state"
    assert stream_kind(CONTENT_FETCH) == "command"
    assert stream_kind(CONTENT_REPLICATE) == "command"

    with pytest.raises(ValueError, match="no consumer group"):
        group_name(CONTENT_FETCH_POLICY, "replicator")


def test_the_hostname_never_reaches_the_consumer_name(monkeypatch):
    """Unset by default — the name is derived from the *group*, at the wiring seam.

    Host-derived was a leak with no symptom until it fired (#77, archiver#156): a
    consumer registration persists until an explicit ``XGROUP DELCONSUMER``, which
    nothing calls, so every hostname change minted a fresh one and abandoned the
    old along with its PEL. It also misattributed — this VM's hostname is literally
    ``watcher``, so Replicator's consumers read as Watcher's on a broker all three
    services share.

    The patched hostname is the assertion: it must not appear anywhere in the
    settings, so no future default can quietly reintroduce the derivation.
    """
    monkeypatch.delenv("REPLICATOR_CONSUMER_NAME", raising=False)
    monkeypatch.setattr("socket.gethostname", lambda: "vm-1")
    assert get_settings().consumer_name is None


def test_consumer_name_override_still_wins(monkeypatch):
    """The override is how a *second* worker on one host gets its own PEL.

    Two workers sharing a name would share a pending-entries list, which makes
    independent ``claim_stale`` recovery impossible. The derived default names
    slot 1; a second member is configured to ``-2``.
    """
    monkeypatch.setenv("REPLICATOR_CONSUMER_NAME", "replicator-fetch-2")
    assert get_settings().consumer_name == "replicator-fetch-2"


def test_each_group_has_its_own_name_override(monkeypatch):
    """One override per group, mirroring the two group settings themselves.

    A single process-wide override applied to *both* loops, so the documented
    dev-worker invocation registered a ``replicator-fetch-…`` name inside the
    ``replicator.replicate`` group — a consumer whose name misstates its group,
    which is the defect class #77 exists to remove (CR round 1).
    """
    monkeypatch.setenv("REPLICATOR_CONSUMER_NAME", "replicator-fetch-2")
    monkeypatch.delenv("REPLICATOR_REPLICATE_CONSUMER_NAME", raising=False)

    settings = get_settings()
    assert settings.consumer_name == "replicator-fetch-2"
    assert settings.replicate_consumer_name is None


def test_the_two_command_groups_may_not_collide(monkeypatch):
    """One group name per stream, because the override key is the group.

    **Not because the PELs would cross** — they would not, and this docstring said
    they would until CR round 2 checked it against a broker. A group is identified
    by *(stream key, group name)*, so the same name on both command streams is two
    unrelated groups; ``test_a_group_name_is_scoped_to_its_stream`` pins it.

    What the collision actually breaks is ``consumer_name_for``, which decides
    which name override applies by comparing against the group. Equal groups leave
    that question unanswerable, so the config is refused where it is written.
    """
    monkeypatch.setenv("REPLICATOR_CONSUMER_GROUP", "replicator.shared")
    monkeypatch.setenv("REPLICATOR_REPLICATE_CONSUMER_GROUP", "replicator.shared")

    with pytest.raises(ValidationError, match="must name different groups"):
        get_settings()


def test_worst_case_outage_bounds_the_absorb_window(monkeypatch):
    """The figure the unit's StartLimitIntervalSec is sized against (CR #22)."""
    monkeypatch.setenv("REPLICATOR_MAX_CONSECUTIVE_CYCLE_FAILURES", "20")
    monkeypatch.setenv("REPLICATOR_ERROR_BACKOFF_MAX_SECONDS", "30")

    assert get_settings().worst_case_outage_seconds == 600


def test_retention_defaults_are_the_ones_archiver_was_told(monkeypatch):
    """The 7-day TTL is a published commitment (archiver#118), not a tunable guess."""
    for var in (
        "REPLICATOR_BLOB_TTL_SECONDS",
        "REPLICATOR_BLOB_TEMP_GRACE_SECONDS",
        "REPLICATOR_BLOB_MAX_TOTAL_BYTES",
    ):
        monkeypatch.delenv(var, raising=False)

    settings = get_settings()
    assert settings.blob_ttl_seconds == 604_800
    assert settings.blob_temp_grace_seconds == 3_600
    assert settings.blob_max_total_bytes == 2 * 1024**3


def test_the_temp_grace_is_far_shorter_than_the_ttl(monkeypatch):
    """Two clocks over one tree, and confusing them reaps a live write.

    A temporary exists across a single store; a blob has to outlive a consumer's
    backlog. Defaulting them anywhere near each other would mean either debris
    lingering for a week or a writer's os.replace racing the sweep.
    """
    settings = get_settings()
    assert settings.blob_temp_grace_seconds < settings.blob_ttl_seconds


def test_retention_env_overrides(monkeypatch):
    monkeypatch.setenv("REPLICATOR_BLOB_TTL_SECONDS", "60")
    monkeypatch.setenv("REPLICATOR_BLOB_SWEEP_INTERVAL_SECONDS", "5")
    monkeypatch.setenv("REPLICATOR_BLOB_MAX_TOTAL_BYTES", "1024")

    settings = get_settings()
    assert settings.blob_ttl_seconds == 60
    assert settings.blob_sweep_interval_seconds == 5
    assert settings.blob_max_total_bytes == 1024


def test_the_pacing_default_matches_what_watcher_already_commits_to(monkeypatch):
    """1.0s is Watcher's own DEFAULT_MIN_INTERVAL, and that is the whole argument.

    The politeness *numbers* belong to the issuer under the boundaries charter,
    so until the policy stream carries them the interim must not invent one. A
    change here is a change to what the cluster promises origins (#12).
    """
    monkeypatch.delenv("REPLICATOR_MIN_HOST_INTERVAL_SECONDS", raising=False)

    assert get_settings().min_host_interval_seconds == 1.0


def test_pacing_can_be_disabled_and_configured(monkeypatch):
    monkeypatch.setenv("REPLICATOR_MIN_HOST_INTERVAL_SECONDS", "0")
    assert get_settings().min_host_interval_seconds == 0

    get_settings.cache_clear()
    monkeypatch.setenv("REPLICATOR_MIN_HOST_INTERVAL_SECONDS", "2.5")
    assert get_settings().min_host_interval_seconds == 2.5


@pytest.mark.parametrize("value", ["-1", "7200"], ids=["negative", "over-the-cap"])
def test_an_out_of_range_pacing_interval_fails_at_startup(monkeypatch, value):
    """The cap has to bite where the comment says it does (CR #14).

    Past an hour the command parks and re-parks without ever dead-lettering —
    transient failures are exempt from the delivery ceiling — while the issuer's
    reaper concludes loss. A fat-fingered extra zero must fail loudly at
    construction rather than become a black hole that reads as healthy.
    """
    monkeypatch.setenv("REPLICATOR_MIN_HOST_INTERVAL_SECONDS", value)

    with pytest.raises(ValidationError):
        Settings()


@pytest.mark.parametrize("value", ["0", "-1", "1e30"], ids=["zero", "negative", "absurd"])
def test_an_out_of_range_blob_ttl_fails_at_startup(monkeypatch, value):
    """The TTL is arithmetic now, so an absurd value is a crash rather than a knob (CR #7).

    Since #28 the handler publishes ``stored_at + blob_ttl_seconds``. An
    unbounded float makes that addition raise ``OverflowError`` — *after* the
    bytes are on disk, and not a transient error, so the command burns the
    delivery ceiling and dead-letters while its blob stays behind as an orphan.
    A config typo should not be able to manufacture those.

    Zero and negative are refused for a plainer reason: they expire every blob
    the moment it is written, which the sweep would carry out.
    """
    monkeypatch.setenv("REPLICATOR_BLOB_TTL_SECONDS", value)

    with pytest.raises(ValidationError):
        Settings()


def test_the_blob_backend_defaults_to_local(monkeypatch):
    """#7 ships the object store dark: the compiled-in default does not move.

    Watcher parses ``blob_uri`` into a filesystem path and re-issues — uncapped —
    when it cannot open one (CannObserv/watcher#275). A default that flipped with
    the code would turn every deploy of this branch into an unbounded re-fetch
    loop against real origins. The backend moves when an operator moves it.
    """
    for var in ("REPLICATOR_BLOB_BACKEND", "REPLICATOR_BLOB_BUCKET", "REPLICATOR_BLOB_PREFIX"):
        monkeypatch.delenv(var, raising=False)

    settings = get_settings()
    assert settings.blob_backend == "local"
    assert settings.blob_bucket == ""
    assert settings.blob_prefix == "blobs"


def test_the_gcs_backend_is_selected_by_env(monkeypatch):
    monkeypatch.setenv("REPLICATOR_BLOB_BACKEND", "gcs")
    monkeypatch.setenv("REPLICATOR_BLOB_BUCKET", "a-temp-bucket")
    monkeypatch.setenv("REPLICATOR_BLOB_PREFIX", "/tmp-blobs/")

    settings = get_settings()
    assert settings.blob_backend == "gcs"
    assert settings.blob_bucket == "a-temp-bucket"
    # Normalized at the edge: the prefix is joined into an object key, and a
    # stray slash either side produces `//` or a key rooted differently from the
    # one `uri_for` derives — which is the comparison the replicate guard makes.
    assert settings.blob_prefix == "tmp-blobs"


def test_an_unknown_blob_backend_fails_at_startup(monkeypatch):
    """A typo must not fall back to a working backend and hide itself."""
    monkeypatch.setenv("REPLICATOR_BLOB_BACKEND", "gcs2")

    with pytest.raises(ValidationError):
        get_settings()


def test_the_gcs_backend_without_a_bucket_fails_at_startup(monkeypatch):
    """No bucket, no store — and the failure belongs at boot, not at the first fetch.

    Deferring it would announce `gs:///<key>` on `content.blobs`, a URI no
    consumer can open and none can distinguish from a reaped blob.
    """
    monkeypatch.setenv("REPLICATOR_BLOB_BACKEND", "gcs")
    monkeypatch.delenv("REPLICATOR_BLOB_BUCKET", raising=False)

    with pytest.raises(ValidationError, match="REPLICATOR_BLOB_BUCKET"):
        get_settings()


def test_the_blob_timeout_is_configurable_and_below_the_shutdown_budget(monkeypatch):
    """CR #8: the store's timeout is host configuration, like every other timeout.

    It is also the one that runs beyond cancellation — `asyncio.to_thread` — so
    it lands in the unit's `TimeoutStopSec` budget rather than merely bounding a
    handler. `tests/test_deploy.py` asserts the sum; this fixes the default it
    sums.
    """
    monkeypatch.delenv("REPLICATOR_BLOB_TIMEOUT_SECONDS", raising=False)
    assert get_settings().blob_timeout_seconds == 30.0

    monkeypatch.setenv("REPLICATOR_BLOB_TIMEOUT_SECONDS", "45")
    get_settings.cache_clear()
    assert get_settings().blob_timeout_seconds == 45.0


def test_a_non_positive_blob_timeout_fails_at_startup(monkeypatch):
    """Zero is not "no timeout" — it is an operation that can never complete."""
    monkeypatch.setenv("REPLICATOR_BLOB_TIMEOUT_SECONDS", "0")

    with pytest.raises(ValidationError):
        get_settings()


def test_the_destination_guard_defaults_to_unset(monkeypatch):
    """Unset is the *default* table, not an empty one (#95).

    The field carries ``None`` rather than a spelled-out list so the deny set
    has one home — ``src.worker.egress`` — instead of two that drift. What
    ``None`` then means is that module's test to make.
    """
    monkeypatch.delenv("REPLICATOR_BLOCKED_DESTINATIONS", raising=False)

    assert Settings().blocked_destination_cidrs is None


def test_the_destination_guard_takes_a_comma_separated_list(monkeypatch):
    """Comma-separated, not JSON.

    pydantic-settings reads a ``list``-annotated field as JSON, which would make
    the operator's env line ``["10.0.0.0/8", ...]`` — quoting no one gets right
    in a systemd-read file on the first try. The field is a plain string and the
    split is ours.
    """
    monkeypatch.setenv("REPLICATOR_BLOCKED_DESTINATIONS", "10.0.0.0/8, 127.0.0.0/8 ")

    assert Settings().blocked_destination_cidrs == ("10.0.0.0/8", "127.0.0.0/8")


def test_a_destination_guard_naming_nothing_is_refused(monkeypatch):
    """There is no spelling that means "fetch anything".

    An empty value is the shape a hurried afternoon reaches for, and nothing
    afterwards reads it back. Refused at settings construction — before the
    group is joined and before a command can be read — like the gcs/bucket
    pairing above.
    """
    monkeypatch.setenv("REPLICATOR_BLOCKED_DESTINATIONS", "  ,  ")

    with pytest.raises(ValidationError, match="names no range"):
        Settings()


def test_the_whole_fetch_ceiling_defaults_to_the_per_operation_one(monkeypatch):
    """#104: the one number that bounds a fetch end to end, not per operation.

    Equal to ``REPLICATOR_MAX_FETCH_TIMEOUT_SECONDS`` by default, so the slowest
    single operation a command may ask for still fits inside it, and 50x the
    slowest fetch the journal recorded before it existed (2.3 s over 293).
    """
    monkeypatch.delenv("REPLICATOR_MAX_FETCH_SECONDS", raising=False)
    monkeypatch.delenv("REPLICATOR_MAX_FETCH_TIMEOUT_SECONDS", raising=False)

    settings = Settings()

    assert settings.max_fetch_seconds == 120.0
    assert settings.max_fetch_seconds >= settings.max_fetch_timeout_seconds


def test_an_operator_can_raise_the_whole_fetch_ceiling(monkeypatch):
    """CR 9: the setting an operator is told to raise is one they can raise.

    Every other branch of the validator had a test — derived, lowered, refused —
    and the one where the variable is set to a value it accepts had none, so
    nothing said the documented answer to "my corpus has slower fetches" works.
    """
    monkeypatch.setenv("REPLICATOR_MAX_FETCH_SECONDS", "240")
    monkeypatch.delenv("REPLICATOR_MAX_FETCH_TIMEOUT_SECONDS", raising=False)

    settings = Settings()

    assert settings.max_fetch_seconds == 240.0
    assert settings.max_fetch_timeout_seconds == 120.0


@pytest.mark.parametrize("value", ["0", "-5", "nan", "inf"])
def test_a_whole_fetch_ceiling_that_is_not_a_duration_fails_at_startup(monkeypatch, value):
    monkeypatch.setenv("REPLICATOR_MAX_FETCH_SECONDS", value)

    with pytest.raises(ValidationError, match="REPLICATOR_MAX_FETCH_SECONDS"):
        Settings()


@pytest.mark.parametrize("value", ["0", "-5", "nan", "inf"])
def test_a_per_operation_ceiling_that_is_not_a_duration_fails_at_startup(monkeypatch, value):
    """CR 10: the ceiling #104 derives from must be a number, or neither guard holds.

    Two failures, both silent. `inf` derives a whole-fetch deadline of `inf`,
    which ``asyncio.timeout`` accepts and never fires — a worker that boots with
    the guard absent, printing `inf` on its ready line as though it were a
    setting. `nan` disarms #11's own ceiling instead: every comparison against it
    is false, so a command asking for any timeout at all is accepted.
    """
    monkeypatch.setenv("REPLICATOR_MAX_FETCH_TIMEOUT_SECONDS", value)

    with pytest.raises(ValidationError, match="REPLICATOR_MAX_FETCH_TIMEOUT_SECONDS"):
        Settings()


def test_an_unset_whole_fetch_ceiling_follows_a_raised_per_operation_one(monkeypatch):
    """CR 1: a deployment that raised the per-operation ceiling still boots.

    The floor below refuses a whole-fetch ceiling *set* under the per-operation
    one. Applied to the default as well, it would have made an env file that was
    valid before #104 — one naming only `REPLICATOR_MAX_FETCH_TIMEOUT_SECONDS`,
    at anything above 120 — a worker that does not start, at the deploy that
    introduced the variable its operator has never heard of. Unset means derived,
    so the invariant holds by construction rather than by refusal.
    """
    monkeypatch.delenv("REPLICATOR_MAX_FETCH_SECONDS", raising=False)
    monkeypatch.setenv("REPLICATOR_MAX_FETCH_TIMEOUT_SECONDS", "300")

    assert Settings().max_fetch_seconds == 300.0


def test_an_unset_whole_fetch_ceiling_is_not_lowered_by_a_lowered_per_operation_one(monkeypatch):
    """Derived means "the larger of the two", never "whatever the other one says".

    An operator who tightens what a command may ask for has said nothing about
    what the worker will spend on a fetch, and reading it as both would shorten
    a bound they never touched.
    """
    monkeypatch.delenv("REPLICATOR_MAX_FETCH_SECONDS", raising=False)
    monkeypatch.setenv("REPLICATOR_MAX_FETCH_TIMEOUT_SECONDS", "30")

    assert Settings().max_fetch_seconds == 120.0


def test_a_whole_fetch_ceiling_under_the_per_operation_one_fails_at_startup(monkeypatch):
    """A command may not be allowed a read timeout its whole fetch could never reach.

    #11 refuses a ``timeout_seconds`` over the ceiling rather than clamping it,
    because a silently shortened timeout reads to the issuer like a slow origin.
    A whole-fetch ceiling under the per-operation one would be that clamp,
    applied to every command that asked for the room it was told it had.
    """
    monkeypatch.setenv("REPLICATOR_MAX_FETCH_TIMEOUT_SECONDS", "120")
    monkeypatch.setenv("REPLICATOR_MAX_FETCH_SECONDS", "60")

    with pytest.raises(ValidationError, match="REPLICATOR_MAX_FETCH_SECONDS"):
        Settings()


def test_no_permanent_bucket_by_default(monkeypatch):
    """Unset reads no permanent store (#114): a host opts in, like the temp bucket."""
    monkeypatch.delenv("REPLICATOR_PERMANENT_BUCKET", raising=False)

    assert get_settings().permanent_bucket == ""


def test_the_permanent_bucket_is_selected_by_env(monkeypatch):
    monkeypatch.setenv("REPLICATOR_PERMANENT_BUCKET", "a-permanent-bucket")

    assert get_settings().permanent_bucket == "a-permanent-bucket"


# The persist loop (#114 step 6).


def test_persist_is_off_unless_an_operator_turns_it_on(monkeypatch):
    """Off by default, and not only for caution: the loop creates its group at boot,
    and a broker that has not granted ``content.persist`` (broker#64) refuses that
    once and for all — ``XGROUP CREATE`` is the one refusal that does not retry, so
    a default-on loop would stop the whole worker, fetch included."""
    monkeypatch.delenv("REPLICATOR_PERSIST_ENABLED", raising=False)

    assert get_settings().persist_enabled is False


def test_persist_needs_a_permanent_store_to_write_to(monkeypatch):
    """Refused where it is written: an enabled loop with nowhere to persist would
    close every command with a failure fact for a host misconfiguration."""
    monkeypatch.setenv("REPLICATOR_PERSIST_ENABLED", "true")
    monkeypatch.delenv("REPLICATOR_PERMANENT_BUCKET", raising=False)

    with pytest.raises(ValidationError, match="REPLICATOR_PERMANENT_BUCKET"):
        get_settings()


def test_persist_with_a_permanent_store_is_accepted(monkeypatch):
    monkeypatch.setenv("REPLICATOR_PERSIST_ENABLED", "true")
    monkeypatch.setenv("REPLICATOR_PERMANENT_BUCKET", "a-permanent-bucket")

    assert get_settings().persist_enabled is True


@pytest.mark.parametrize(
    "other", ["REPLICATOR_CONSUMER_GROUP", "REPLICATOR_REPLICATE_CONSUMER_GROUP"]
)
def test_the_persist_group_may_not_collide_with_another(monkeypatch, other):
    """Three command groups now, and the override is still keyed by group."""
    monkeypatch.setenv(other, "replicator.shared")
    monkeypatch.setenv("REPLICATOR_PERSIST_CONSUMER_GROUP", "replicator.shared")

    with pytest.raises(ValidationError, match="different groups"):
        get_settings()


def test_the_persist_group_has_its_own_name_override(monkeypatch):
    monkeypatch.setenv("REPLICATOR_PERSIST_CONSUMER_NAME", "replicator-persist-2")

    settings = get_settings()
    assert settings.persist_consumer_name == "replicator-persist-2"
    assert settings.replicate_consumer_name is None


# The capture loop (#138).


def test_capture_is_off_unless_an_operator_turns_it_on(monkeypatch):
    """Persist's reason, and the runtime's: the group is created at boot, and the
    host needs the pinned shell installed first."""
    monkeypatch.delenv("REPLICATOR_CAPTURE_ENABLED", raising=False)

    settings = get_settings()
    assert settings.capture_enabled is False
    assert settings.capture_consumer_group == "replicator.capture"
    assert settings.capture_consumer_name is None


def test_the_capture_defaults(monkeypatch):
    settings = get_settings()

    assert settings.capture_max_wait_seconds == 30.0
    assert settings.capture_memory_max_bytes == 1536 * 1024 * 1024
    assert settings.capture_cgroup is True
    assert settings.playwright_browsers_path == Path("/var/lib/replicator/ms-playwright")


def test_the_cgroup_escape_reads_off(monkeypatch):
    """``REPLICATOR_CAPTURE_CGROUP=off`` is the dev run's spelling."""
    monkeypatch.setenv("REPLICATOR_CAPTURE_CGROUP", "off")

    assert get_settings().capture_cgroup is False


@pytest.mark.parametrize("value", ["0", "-1", "nan", "inf"])
def test_the_capture_wait_bound_is_a_finite_positive_number(monkeypatch, value):
    monkeypatch.setenv("REPLICATOR_CAPTURE_MAX_WAIT_SECONDS", value)

    with pytest.raises(ValidationError):
        get_settings()


def test_the_memory_cap_has_a_floor(monkeypatch):
    """Under it the shell cannot start, and every capture would ride the delivery
    ceiling to ``handler_error`` for a host misconfiguration."""
    monkeypatch.setenv("REPLICATOR_CAPTURE_MEMORY_MAX_BYTES", str(64 * 1024 * 1024))

    with pytest.raises(ValidationError):
        get_settings()


def test_an_enabled_capture_needs_room_for_all_three_waits_inside_the_whole_render(
    monkeypatch,
):
    """The first response, ``load`` and the condition are each bounded by the wait;
    launch and the screenshot share the rest. A deadline that cannot hold three full
    waits would turn a slow page's ``wait_timeout`` into a ``handler_error`` (CR 5).
    35 s fits two waits and 30 s inside 120 s, and not three."""
    monkeypatch.setenv("REPLICATOR_CAPTURE_ENABLED", "true")
    monkeypatch.setenv("REPLICATOR_CAPTURE_MAX_WAIT_SECONDS", "35")
    monkeypatch.setenv("REPLICATOR_MAX_FETCH_SECONDS", "120")

    with pytest.raises(ValidationError, match="REPLICATOR_CAPTURE_MAX_WAIT_SECONDS"):
        get_settings()


def test_the_wait_bound_is_only_checked_when_capture_is_on(monkeypatch):
    """A host that never captures keeps booting on whatever it had."""
    monkeypatch.delenv("REPLICATOR_CAPTURE_ENABLED", raising=False)
    monkeypatch.setenv("REPLICATOR_CAPTURE_MAX_WAIT_SECONDS", "50")
    monkeypatch.setenv("REPLICATOR_MAX_FETCH_SECONDS", "120")

    assert get_settings().capture_max_wait_seconds == 50.0


def test_browser_fetch_is_off_unless_an_operator_turns_it_on(monkeypatch):
    """Capture's reason (#63): the pinned shell has to be on the host first."""
    monkeypatch.delenv("REPLICATOR_BROWSER_FETCH_ENABLED", raising=False)

    assert get_settings().browser_fetch_enabled is False


def test_an_enabled_browser_fetch_checks_the_wait_bound_too(monkeypatch):
    """A browser fetch waits on the same bound, under the same deadline (#63)."""
    monkeypatch.delenv("REPLICATOR_CAPTURE_ENABLED", raising=False)
    monkeypatch.setenv("REPLICATOR_BROWSER_FETCH_ENABLED", "true")
    monkeypatch.setenv("REPLICATOR_CAPTURE_MAX_WAIT_SECONDS", "35")
    monkeypatch.setenv("REPLICATOR_MAX_FETCH_SECONDS", "120")

    with pytest.raises(ValidationError, match="REPLICATOR_CAPTURE_MAX_WAIT_SECONDS"):
        get_settings()


def test_the_default_wait_bound_fits_the_default_deadline(monkeypatch):
    monkeypatch.setenv("REPLICATOR_CAPTURE_ENABLED", "true")

    settings = get_settings()
    assert 3 * settings.capture_max_wait_seconds + 30 <= settings.max_fetch_seconds


@pytest.mark.parametrize(
    "other",
    [
        "REPLICATOR_CONSUMER_GROUP",
        "REPLICATOR_REPLICATE_CONSUMER_GROUP",
        "REPLICATOR_PERSIST_CONSUMER_GROUP",
    ],
)
def test_the_capture_group_may_not_collide_with_another(monkeypatch, other):
    monkeypatch.setenv(other, "replicator.shared")
    monkeypatch.setenv("REPLICATOR_CAPTURE_CONSUMER_GROUP", "replicator.shared")

    with pytest.raises(ValidationError, match="different groups"):
        get_settings()


# The captures bucket (#189, archiver#380 D4).


def test_there_is_no_default_capture_bucket(monkeypatch):
    monkeypatch.delenv("REPLICATOR_CAPTURE_BUCKET", raising=False)

    assert get_settings().capture_bucket == ""


def test_the_capture_prefixes_are_constants_the_provisioning_repeats():
    """Not settings: the lifecycle rule and the IAM condition carry ``temp/``, and
    Archiver's derivation carries ``blobs`` — a knob would disagree with each."""
    assert config_module.CAPTURE_TEMP_PREFIX == "temp"
    assert config_module.CAPTURE_KEPT_PREFIX == "blobs"


def test_capture_on_the_object_store_needs_a_capture_bucket(monkeypatch):
    """Captures would otherwise have nowhere to land but the raw bucket."""
    monkeypatch.setenv("REPLICATOR_CAPTURE_ENABLED", "true")
    monkeypatch.setenv("REPLICATOR_BLOB_BACKEND", "gcs")
    monkeypatch.setenv("REPLICATOR_BLOB_BUCKET", "a-temp-bucket")
    monkeypatch.delenv("REPLICATOR_CAPTURE_BUCKET", raising=False)

    with pytest.raises(ValidationError, match="REPLICATOR_CAPTURE_BUCKET"):
        get_settings()


def test_capture_and_persist_need_a_capture_bucket_on_any_backend(monkeypatch):
    """Under ``local`` too: the only other kept store is the raw one."""
    monkeypatch.setenv("REPLICATOR_CAPTURE_ENABLED", "true")
    monkeypatch.setenv("REPLICATOR_PERSIST_ENABLED", "true")
    monkeypatch.setenv("REPLICATOR_PERMANENT_BUCKET", "a-permanent-bucket")
    monkeypatch.delenv("REPLICATOR_BLOB_BACKEND", raising=False)
    monkeypatch.delenv("REPLICATOR_CAPTURE_BUCKET", raising=False)

    with pytest.raises(ValidationError, match="REPLICATOR_CAPTURE_BUCKET"):
        get_settings()


def test_capture_on_the_local_backend_without_persist_needs_no_bucket(monkeypatch):
    """Dev and tests: captures land in the local captures root and nothing keeps them."""
    monkeypatch.setenv("REPLICATOR_CAPTURE_ENABLED", "true")
    monkeypatch.delenv("REPLICATOR_BLOB_BACKEND", raising=False)
    monkeypatch.delenv("REPLICATOR_PERSIST_ENABLED", raising=False)
    monkeypatch.delenv("REPLICATOR_CAPTURE_BUCKET", raising=False)

    assert get_settings().capture_enabled is True


def test_production_shaped_capture_settings_are_accepted(monkeypatch):
    monkeypatch.setenv("REPLICATOR_CAPTURE_ENABLED", "true")
    monkeypatch.setenv("REPLICATOR_PERSIST_ENABLED", "true")
    monkeypatch.setenv("REPLICATOR_BLOB_BACKEND", "gcs")
    monkeypatch.setenv("REPLICATOR_BLOB_BUCKET", "a-temp-bucket")
    monkeypatch.setenv("REPLICATOR_PERMANENT_BUCKET", "a-permanent-bucket")
    monkeypatch.setenv("REPLICATOR_CAPTURE_BUCKET", "a-captures-bucket")

    assert get_settings().capture_bucket == "a-captures-bucket"


@pytest.mark.parametrize("other", ["REPLICATOR_BLOB_BUCKET", "REPLICATOR_PERMANENT_BUCKET"])
def test_the_capture_bucket_is_never_a_raw_bucket(monkeypatch, other):
    """Equal to either, requirement 1 is false by configuration: a raw blob and a
    capture would share the bucket Archiver is granted to read."""
    monkeypatch.setenv("REPLICATOR_BLOB_BACKEND", "gcs")
    monkeypatch.setenv("REPLICATOR_BLOB_BUCKET", "a-temp-bucket")
    monkeypatch.setenv("REPLICATOR_PERMANENT_BUCKET", "a-permanent-bucket")
    monkeypatch.setenv(
        "REPLICATOR_CAPTURE_BUCKET",
        {
            "REPLICATOR_BLOB_BUCKET": "a-temp-bucket",
            "REPLICATOR_PERMANENT_BUCKET": "a-permanent-bucket",
        }[other],
    )

    with pytest.raises(ValidationError, match=other):
        get_settings()


# The media loop (#362).

GIB = 1024**3


def test_media_is_off_unless_an_operator_turns_it_on(monkeypatch):
    """Persist's and capture's reason: the group is created at boot, on a broker that
    may not grant ``content.media`` yet (broker#185)."""
    monkeypatch.delenv("REPLICATOR_MEDIA_ENABLED", raising=False)

    settings = get_settings()
    assert settings.media_enabled is False
    assert settings.media_consumer_group == "replicator.media"
    assert settings.media_consumer_name is None


def test_the_media_defaults_are_the_ones_named_on_the_issue(monkeypatch):
    """The numbers #362's pre-flight posted for broker#185 and archiver#662: a 4 h
    deadline and a reclaim idle 10 minutes past it. The ceiling is 12 GiB, ~10.3 h of
    TVW, raised on one measured TVW command with the deadline unchanged (#372)."""
    monkeypatch.delenv("REPLICATOR_MEDIA_HOLDS_DIR")  # the suite's scratch path (#390)
    settings = get_settings()

    assert settings.media_max_seconds == 14_400
    assert settings.media_claim_min_idle_ms == 15_000_000
    assert settings.media_max_bytes == 12 * GIB
    # 60 GiB root (#372): df's total is 60,462,211,072 B, and 16% of it (9.67 GB) keeps
    # a full scratch under the disk sensor's 84% line. 10 GiB puts the worst case at 82.2%.
    assert settings.media_disk_reserve_bytes == 10 * GIB
    assert settings.media_scratch_dir == Path("/var/lib/replicator/media")
    assert settings.media_holds_dir == Path("/var/lib/replicator/media-holds")
    assert settings.media_seed_index_file is None
    assert settings.media_upload_chunk_bytes == 16 * 1024 * 1024
    # One command at a time unless an operator raises it (#370).
    assert settings.media_concurrency == 1


def test_a_media_reclaim_idle_inside_the_deadline_is_refused(monkeypatch):
    """A running command must never be reclaimed: the idle has to outlast the deadline."""
    monkeypatch.setenv("REPLICATOR_MEDIA_MAX_SECONDS", "3600")
    monkeypatch.setenv("REPLICATOR_MEDIA_CLAIM_MIN_IDLE_MS", "3600000")

    with pytest.raises(ValidationError, match="REPLICATOR_MEDIA_CLAIM_MIN_IDLE_MS"):
        get_settings()


@pytest.mark.parametrize("value", ["0", "-1", "9"])
def test_media_concurrency_is_between_one_and_eight(monkeypatch, value):
    monkeypatch.setenv("REPLICATOR_MEDIA_CONCURRENCY", value)

    with pytest.raises(ValidationError):
        get_settings()


def test_one_media_consumer_name_for_more_than_one_loop_is_refused(monkeypatch):
    """#370 Finding 6: N loops under one name would share one pending list."""
    monkeypatch.setenv("REPLICATOR_MEDIA_CONSUMER_NAME", "replicator-media-dev")
    monkeypatch.setenv("REPLICATOR_MEDIA_CONCURRENCY", "2")

    with pytest.raises(ValidationError, match="REPLICATOR_MEDIA_CONSUMER_NAME"):
        get_settings()


def test_a_media_consumer_name_with_one_loop_stands(monkeypatch):
    monkeypatch.setenv("REPLICATOR_MEDIA_CONSUMER_NAME", "replicator-media-dev")
    monkeypatch.setenv("REPLICATOR_MEDIA_CONCURRENCY", "1")

    assert get_settings().media_consumer_name == "replicator-media-dev"


@pytest.mark.parametrize("value", ["0", "-1", "nan", "inf"])
def test_the_media_deadline_is_a_finite_positive_number(monkeypatch, value):
    monkeypatch.setenv("REPLICATOR_MEDIA_MAX_SECONDS", value)

    with pytest.raises(ValidationError):
        get_settings()


def test_the_upload_chunk_is_a_multiple_of_256_kib(monkeypatch):
    """GCS refuses any other non-final chunk of a resumable upload."""
    monkeypatch.setenv("REPLICATOR_MEDIA_UPLOAD_CHUNK_BYTES", str(1_000_000))

    with pytest.raises(ValidationError):
        get_settings()


def test_media_needs_the_permanent_store(monkeypatch):
    """The analysis copy goes there, and nowhere else."""
    monkeypatch.setenv("REPLICATOR_MEDIA_ENABLED", "true")
    monkeypatch.delenv("REPLICATOR_PERMANENT_BUCKET", raising=False)

    with pytest.raises(ValidationError, match="REPLICATOR_PERMANENT_BUCKET"):
        get_settings()


def test_media_with_the_permanent_store_boots(monkeypatch):
    monkeypatch.setenv("REPLICATOR_MEDIA_ENABLED", "true")
    monkeypatch.setenv("REPLICATOR_PERMANENT_BUCKET", "a-permanent-bucket")

    assert get_settings().media_enabled is True


@pytest.mark.parametrize(
    "other",
    [
        "REPLICATOR_CONSUMER_GROUP",
        "REPLICATOR_REPLICATE_CONSUMER_GROUP",
        "REPLICATOR_PERSIST_CONSUMER_GROUP",
        "REPLICATOR_CAPTURE_CONSUMER_GROUP",
    ],
)
def test_the_media_group_may_not_collide_with_another(monkeypatch, other):
    monkeypatch.setenv(other, "replicator.shared")
    monkeypatch.setenv("REPLICATOR_MEDIA_CONSUMER_GROUP", "replicator.shared")

    with pytest.raises(ValidationError, match="different groups"):
        get_settings()
