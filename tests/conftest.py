"""Shared test fixtures — HTTP client, a fake Redis broker, and a live one.

The fake serves the default suite; ``real_redis`` serves ``@pytest.mark.integration``,
where the assertion is about *when* Redis acts rather than what state results.

Replicator is DB-free: its durable state is the Redis consumer group's pending
entries list plus content-addressed blobs on disk, so there is no engine,
session, or savepoint machinery here.
"""

import ipaddress
import logging
import os
import shutil
from collections.abc import AsyncGenerator, Mapping
from pathlib import Path

import pytest
from co_core_aio.gcs import AsyncGcsDriver
from co_core_sync.drivers.blobstore import GcsBlobStore
from httpx import ASGITransport, AsyncClient
from redis.asyncio import ConnectionPool, Redis
from redis.exceptions import AuthenticationError, AuthorizationError
from redis.exceptions import ConnectionError as RedisConnectionError
from redis.exceptions import TimeoutError as RedisTimeoutError

from src.core.config import get_settings

# A scratch valkey-server on this host, never the broker: that has had one
# database since broker#5, so db 15 does not exist there and db 0 is the one
# real_redis refuses (#90).
DEFAULT_TEST_REDIS_URL = "redis://localhost:6379/15"

# By name, never by resolution: resolving would itself be a network act, and an
# answer is only as good as whoever gave it. IP literals go to `is_loopback`
# instead, which is all of 127.0.0.0/8 and ::1 (#132).
LOOPBACK_HOSTNAMES = frozenset({"localhost"})

# Keys a crashed run left behind get a TTL rather than an immediate delete: long
# enough that a concurrent run's stream is never pulled out from under it. Sized
# above pytest's `timeout = 300` (pyproject.toml), which is how long a
# concurrent test is permitted to run — change one, revisit the other.
LEFTOVER_TTL_SECONDS = 900

# Production configuration an agent's shell is *told* to carry: AGENTS.md's
# Common Commands snippet loads `/etc/replicator/.env` before any repo command,
# so `uv run pytest` inherits the worker's ADC and — once #50 provisions it — the
# production alias table. None of it has any business reaching a test, and the
# autouse fixture below removes it rather than trusting no test reads it.
#
# The blob pair joined the list in CR round 2, and the reason is that the two
# documented procedures contradicted each other. That same snippet also carries
# `REPLICATOR_BLOB_BACKEND=gcs` and the production `REPLICATOR_BLOB_BUCKET`, so
# loading it and then running AGENTS.md's own `-m integration` command failed the
# policy-replay test on `constructed a real GcsBlobStore('co-gcs-blobs')`. The
# construction guard below did its job — but a guard firing is the last line, not
# the plan, and that failure reads like a security incident rather than the config
# collision it is. Scrubbed here so a run under the production shell resolves the
# same backend a fresh clone does.
PRODUCTION_ENV = (
    "REPLICATOR_REPLICATION_ALIASES_FILE",
    # Production will set it (#216); a test that inherited it would load the host's
    # real bindings. test_every_credential_setting_is_scrubbed requires it by name.
    "REPLICATOR_FETCH_CREDENTIALS_FILE",
    "GOOGLE_APPLICATION_CREDENTIALS",
    "REPLICATOR_BLOB_BACKEND",
    "REPLICATOR_BLOB_BUCKET",
    "REPLICATOR_PERMANENT_BUCKET",
    # Production sets it (#189). Every `*_bucket` setting must be here, and
    # test_every_bucket_setting_is_scrubbed fails on one that is not.
    "REPLICATOR_CAPTURE_BUCKET",
    # Scrubbed with the bucket it requires, or the day an operator turns persist
    # on, every `Settings()` here refuses persist-without-a-bucket (#114 CR 3).
    "REPLICATOR_PERSIST_ENABLED",
    # Production turned these two on, and with them in, every `Settings()` here
    # switches capture or the browser path on: `run()` creates capture's group, and
    # a test's short REPLICATOR_MAX_FETCH_SECONDS fails the wait bound. 5 failures
    # after load_env (#182). Every bool setting must be here, and
    # test_every_switch_on_settings_is_scrubbed fails on one that is not.
    "REPLICATOR_CAPTURE_ENABLED",
    "REPLICATOR_BROWSER_FETCH_ENABLED",
    # #362's switch, scrubbed before production turns it on: on, every `run()` a
    # test makes would create the media group and wipe the media scratch.
    "REPLICATOR_MEDIA_ENABLED",
    # The host's Gate B index: a test that inherited it would read production's.
    "REPLICATOR_MEDIA_SEED_INDEX_FILE",
    # Production does not set this one. It is here because it is a switch: a dev
    # shell's `off` would move capture's tests off the cgroup path (#182).
    "REPLICATOR_CAPTURE_CGROUP",
    # The broker URL carries the `replicator` ACL password, and a test that
    # inherited it printed it in an assertion diff (#187). No test needs it: the
    # live-broker fixtures read REPLICATOR_TEST_REDIS_URL. Every setting that can
    # carry a credential must be here, and
    # test_every_credential_setting_is_scrubbed fails on one that is not.
    "REPLICATOR_REDIS_URL",
)

# The test destination, and the identity to reach it with. **Neither has a
# default** (#38, #51): absent means the `@pytest.mark.gcs` tests skip, and never
# means "use whatever the code would have picked" — which on a worker configured
# for production is the production bucket. `REPLICATOR_TEST_REDIS_URL` may
# default because localhost is never the broker, the broker has no db 15, and
# `real_redis` refuses db 0 and any non-loopback host outright; no bucket name
# has that property.
TEST_BUCKET_ENV = "REPLICATOR_TEST_GCS_BUCKET"
TEST_CREDENTIALS_ENV = "REPLICATOR_TEST_GCS_CREDENTIALS"

# The temp-blob destination (#7), and deliberately **not** the same bucket as the
# replicate one. The grants are opposites: the replicate SA holds no `delete` at
# all, which is what puts T4's "never overwrite, never delete" at IAM rather than
# only in our code, while a temp store exists to have its objects expire. One
# bucket serving both means either the temp store cannot reap or the permanent
# store can be erased — and only one of those two failures is recoverable.
#
# No default, for the reason `TEST_BUCKET_ENV` has none: absent means skip, never
# "use whatever the code would have picked".
TEST_BLOB_BUCKET_ENV = "REPLICATOR_TEST_BLOB_BUCKET"

# The permanent store's test twin (#114): a second `GcsBlobStore` destination, so
# the store guard admits whichever of the two a host provisioned. No default.
TEST_PERMANENT_BUCKET_ENV = "REPLICATOR_TEST_PERMANENT_BUCKET"


def resolve_test_bucket(env: Mapping[str, str]) -> str | None:
    """The configured test bucket, or ``None``. Deliberately not a lookup with a default."""
    return env.get(TEST_BUCKET_ENV)


def resolve_test_blob_bucket(env: Mapping[str, str]) -> str | None:
    """The configured temp-blob test bucket, or ``None``. No default, same rule (#7)."""
    return env.get(TEST_BLOB_BUCKET_ENV)


def resolve_test_permanent_bucket(env: Mapping[str, str]) -> str | None:
    """The configured permanent-store test bucket, or ``None``. Same rule (#114)."""
    return env.get(TEST_PERMANENT_BUCKET_ENV)


# What scripts/rcli.sh, check_redis_floor.sh and their stub clients run, and no
# more. `timeout` is one: a test of its absence deletes it.
CLIENT_FREE_TOOLS = ("bash", "env", "cat", "grep", "mktemp", "rm", "sed", "sleep", "timeout", "tr")


def client_free_bin(directory: Path) -> Path:
    """A PATH directory holding the shell tools above and no Redis or Valkey client.

    The tests that stub ``valkey-cli`` put their stub here, never in front of
    ``/usr/bin``. That is where this host's real clients live. A stub named one way and a
    script calling the other would then reach the real one, which dials ``broker:6379``
    with a fake credential: a WRONGPASS in co-broker's ``ACL LOG`` (#256).
    """
    directory.mkdir(parents=True, exist_ok=True)
    for tool in CLIENT_FREE_TOOLS:
        source = shutil.which(tool)
        assert source, f"{tool} is not on PATH; the stubbed-client tests need it"
        (directory / tool).symlink_to(source)
    return directory


def guarded_init(
    original,
    expected: str | tuple[str, ...] | None,
    *,
    label: str = "AsyncGcsDriver",
    env_name: str = TEST_BUCKET_ENV,
    marked: bool = False,
):
    """Wrap a bucket-taking ``__init__`` so a wrong bucket is refused before ADC.

    Two constructors are wrapped by this now — ``AsyncGcsDriver`` (replicate
    destinations) and ``GcsBlobStore`` (#7's temp store) — which is why ``label``
    and ``env_name`` are parameters. A refusal that named the wrong class, or
    sent an operator to the wrong environment variable, is a refusal that costs
    more than it saves.

    The refusal has to precede the call through, not follow it: the real
    ``__init__`` builds ``storage.Client()`` in its own body, which reads the key
    file and on a GCE-style host reaches the metadata server. Checking afterwards
    would authenticate first and object second.

    ``expected=None`` means *no* bucket is acceptable — the state every test that
    is not marked ``gcs`` runs in, so a real driver cannot be constructed by
    accident anywhere in the default suite.

    ``expected`` may be several buckets: ``GcsBlobStore`` has two test
    destinations since #114, the temp twin and the permanent twin.

    The bucket is read from either call form. `AsyncGcsDriver(bucket=...)` is as
    legal as the positional call, and a guard that inspected ``args[0]`` alone
    would pass every keyword call straight through while reading as though it
    refused them.
    """

    def refuse(self, *args, **kwargs):
        bucket = args[0] if args else kwargs.get("bucket")
        if expected is None and kwargs.get("client") is not None:
            # An injected client inverts what this guard is aimed at: a
            # constructor that resolves ADC *in its own body* and reaches a
            # bucket by name. A caller supplying the client has already made that
            # impossible — no credential to resolve, no bucket but the one the
            # client offers — and an unmarked test cannot build a real client
            # anyway, because the scrub above leaves no identity to resolve.
            #
            # Without it, `tests/storage/test_shared_store.py` would have to claim the
            # `gcs` mark to test decisions that touch no network, which is the
            # mark losing its meaning.
            #
            # **Scoped to `expected is None`, which is the unmarked state**
            # (CR #4). Ahead of the bucket comparison it also admitted a *marked*
            # test — the one case with a real credential resolved — so
            # `AsyncGcsDriver("<production>", client=storage.Client())` would
            # have passed where it used to be refused. The carve-out is about
            # tests that reach no network at all; the moment a destination is
            # expected, the destination is checked.
            return original(self, *args, **kwargs)
        if expected is None and marked:
            # Marked, so the intent was legitimate; the host just has not
            # provisioned *this* destination. Distinguished from the unmarked
            # refusal because the remedies are opposite — one is a code change,
            # the other an operator one — and the two destinations are
            # provisioned independently, so a host with one and not the other is
            # an ordinary state rather than a broken one.
            raise AssertionError(
                f"{label}({bucket!r}) needs {env_name}, which is unset — depend on "
                f"the bucket fixture, which skips instead of failing"
            )
        if expected is None:
            raise AssertionError(
                f"a test that is not marked @pytest.mark.gcs constructed a real "
                f"{label}({bucket!r}) — mark it, or use a stub"
            )
        if bucket not in ((expected,) if isinstance(expected, str) else expected):
            raise AssertionError(
                f"refusing {label}({bucket!r}): a gcs test may only reach "
                f"{expected!r}, the bucket named by {env_name}"
            )
        return original(self, *args, **kwargs)

    return refuse


@pytest.fixture(scope="session")
def anyio_backend():
    return "asyncio"


@pytest.fixture(autouse=True)
def _no_production_destination(request, monkeypatch, tmp_path):
    """Production is unreachable from every test, and reachable from none by default.

    Two halves, because the two failure modes are different. The environment
    scrub handles *inheritance* — the production ADC and alias table an agent's
    shell was told to load. The driver patch handles *construction*, which is the
    only way a bucket name becomes a write, and it fires before any credential is
    touched (see ``guarded_init``).

    A ``@pytest.mark.gcs`` test opts back in explicitly: it gets the test
    identity, and whichever of the three test buckets the host has provisioned,
    all from variables with no default. A missing *identity* skips here; a
    missing *bucket* skips in the fixture that hands it over, because the
    replicate destination, #7's temp-blob destination and #114's permanent-store
    twin are provisioned independently and a host with one should still run its
    tests.

    Nothing in the tree reaches a real driver today — ``test_main_writers.py``
    stubs it — but that is an accident of how those tests are written rather than
    a property anyone asserted, and it is the accident #38 objects to.

    **What this does not cover, and what covers it instead** (CR #8). The patch
    is on ``AsyncGcsDriver``; a test reaching for ``google.cloud.storage``
    directly goes around it. Unmarked, the scrub above is what stops it — with no
    ``GOOGLE_APPLICATION_CREDENTIALS`` there is no identity to resolve. Marked,
    it has one, and the thing standing between it and production is **IAM**: the
    test SA holds ``objectAdmin`` on the test bucket and no write at all on the
    production one (docs/INFRASTRUCTURE.md names both). That is deliberate rather than
    residual — a fixture is a promise this repo makes to itself, and the grant is
    the one a mistake cannot talk its way past. ``test_replicate_writer_gcs.py``
    uses the raw client for exactly this reason: its assertions must not run
    through the driver they are checking.
    """
    for name in PRODUCTION_ENV:
        monkeypatch.delenv(name, raising=False)
    # The default is the production directory, and since #390 every fetch reads it: a test
    # on the worker's host would obey whatever hold is live there. A path nothing creates.
    monkeypatch.setenv("REPLICATOR_MEDIA_HOLDS_DIR", str(tmp_path / "no-holds"))

    marked = request.node.get_closest_marker("gcs") is not None
    expected_driver = expected_store = None
    if marked:
        credentials = os.environ.get(TEST_CREDENTIALS_ENV)
        if not credentials:
            pytest.skip(f"{TEST_CREDENTIALS_ENV} is unset — no test identity to write as (#50)")
        monkeypatch.setenv("GOOGLE_APPLICATION_CREDENTIALS", credentials)
        # Resolved independently, and neither absence skips here: the two
        # destinations are provisioned separately (#7 adds the second), so a host
        # with one and not the other must still run the tests for the one it has.
        # The per-bucket skip belongs to the fixture a test actually depends on.
        expected_driver = resolve_test_bucket(os.environ)
        stores = (resolve_test_blob_bucket(os.environ), resolve_test_permanent_bucket(os.environ))
        expected_store = tuple(bucket for bucket in stores if bucket) or None

    monkeypatch.setattr(
        AsyncGcsDriver,
        "__init__",
        guarded_init(AsyncGcsDriver.__init__, expected_driver, marked=marked),
    )
    monkeypatch.setattr(
        GcsBlobStore,
        "__init__",
        guarded_init(
            GcsBlobStore.__init__,
            expected_store,
            label="GcsBlobStore",
            env_name=f"{TEST_BLOB_BUCKET_ENV} or {TEST_PERMANENT_BUCKET_ENV}",
            marked=marked,
        ),
    )


@pytest.fixture
def gcs_bucket(request) -> str:
    """The provisioned replicate test bucket, for a ``@pytest.mark.gcs`` test.

    The credential swap already happened in the autouse fixture above. The skip
    lives here rather than there because #7 added a second destination with its
    own variable: skipping every marked test when *either* is unset would tie
    two provisionings that have nothing to do with each other.

    A test still never reads the environment itself, and so still cannot read it
    with a fallback.
    """
    assert request.node.get_closest_marker("gcs"), "gcs_bucket requires @pytest.mark.gcs"
    bucket = resolve_test_bucket(os.environ)
    if not bucket:
        pytest.skip(f"{TEST_BUCKET_ENV} is unset — no test bucket to write to (#50)")
    return bucket


@pytest.fixture
def gcs_blob_bucket(request) -> str:
    """The provisioned temp-blob test bucket, for a ``@pytest.mark.gcs`` test (#7).

    Its twin above, one destination over. Separate because the grants are
    opposites — see ``TEST_BLOB_BUCKET_ENV``.
    """
    assert request.node.get_closest_marker("gcs"), "gcs_blob_bucket requires @pytest.mark.gcs"
    bucket = resolve_test_blob_bucket(os.environ)
    if not bucket:
        pytest.skip(f"{TEST_BLOB_BUCKET_ENV} is unset — no temp-blob bucket to write to (#7)")
    return bucket


@pytest.fixture(autouse=True)
def _clear_settings_cache():
    """Drop the lru_cache so per-test monkeypatched env is actually read."""
    get_settings.cache_clear()
    yield
    get_settings.cache_clear()


@pytest.fixture
async def client() -> AsyncGenerator[AsyncClient]:
    """AsyncClient wired to the app, with its lifespan actually run.

    `ASGITransport` does not drive startup/shutdown, so wrapping the client in
    `lifespan(app)` is what keeps API tests honest — otherwise every route is
    exercised against an app that never started, and a lifespan that raises on
    every real boot leaves the suite green (CR #13).

    Root logging is saved and restored because startup installs a handler
    globally; without this, the first API test would reconfigure logging for
    everything that follows it.
    """
    from src.api.main import app, lifespan

    root = logging.getLogger()
    saved_handlers, saved_level = root.handlers[:], root.level
    try:
        async with lifespan(app):
            transport = ASGITransport(app=app)
            async with AsyncClient(transport=transport, base_url="http://test") as c:
                yield c
    finally:
        root.handlers, root.level = saved_handlers, saved_level


@pytest.fixture
async def fake_redis() -> AsyncGenerator:
    """In-memory Redis standing in for the change-bus broker.

    Streams-capable, so consumer-group calls exercise real command semantics
    without a live server. Integration tests that need the genuine article are
    marked ``@pytest.mark.integration`` and excluded by default.
    """
    from fakeredis.aioredis import FakeRedis

    client = FakeRedis(decode_responses=False)
    client.xautoclaim = _faithful_xautoclaim(client)
    try:
        yield client
    finally:
        await client.aclose()


# XAUTOCLAIM's per-call attempt budget: ``count * 10`` pending entries inspected,
# claimed or not (Redis 7.0 ``xautoclaimCommand``).
XAUTOCLAIM_ATTEMPTS_PER_COUNT = 10


def _faithful_xautoclaim(client):
    """``XAUTOCLAIM`` as Redis 7 implements it, built from primitives fakeredis gets right (#109).

    fakeredis 2.37.0's own returns the highest *claimed* id as the cursor (or the
    ``start`` it was given), never the next id to scan and never ``0-0``, and has
    no attempt budget. ``claim_once`` follows the cursor, and ``start`` is
    inclusive, so on the fake's cursor every walk re-claims the entry it just
    claimed and never learns the list ended. ``XPENDING`` and ``XCLAIM`` are
    sound there — including ``XCLAIM`` dropping a trimmed entry from the PEL and
    returning nothing, as the real server does — so the command is rebuilt from
    them. ``tests/worker/test_fake_xautoclaim_integration.py`` holds this to the real server.
    The primitives are bound here, at fixture creation, so a test that patches
    the client's ``xpending_range`` to simulate a refusal refuses the worker's own
    call and not the broker's internals.

    Per inspected entry, in PEL order from ``start_id`` inclusive, the server's
    order of checks: an entry whose stream entry is gone is removed and reported
    in ``deleted`` whatever its idle time; one younger than ``min_idle_time`` is
    passed over; the rest are claimed. A deleted entry spends ``count`` as a claim
    does — so at ``count=1`` a page reports one or the other, never both. The scan
    stops when ``count`` is spent or the attempt budget is, and the cursor is the
    next PEL id after the last one inspected, or ``0-0`` when there is none. An
    exclusive ``(<id>`` start passes through to ``XPENDING``, which reads it the
    same way.
    """

    xpending_range, xrange, xclaim = client.xpending_range, client.xrange, client.xclaim

    async def xautoclaim(
        name, groupname, consumername, min_idle_time, start_id="0-0", count=None, justid=False
    ):
        assert not justid, "the emulation covers the reply co-core reads"
        count = 100 if count is None else count
        budget = count * XAUTOCLAIM_ATTEMPTS_PER_COUNT
        pel = await xpending_range(name, groupname, min=start_id, max="+", count=budget + 1)
        claimed, deleted = [], []
        inspected = 0
        for entry in pel[:budget]:
            if len(claimed) + len(deleted) == count:
                break
            inspected += 1
            entry_id = entry["message_id"]
            if not await xrange(name, min=entry_id, max=entry_id):
                await xclaim(name, groupname, consumername, 0, [entry_id])
                deleted.append(entry_id)
            elif entry["time_since_delivered"] >= min_idle_time:
                claimed += await xclaim(name, groupname, consumername, 0, [entry_id])
        cursor = pel[inspected]["message_id"] if inspected < len(pel) else b"0-0"
        return [cursor, claimed, deleted]

    return xautoclaim


def redis_target_refusal(url: str) -> str | None:
    """Why ``real_redis`` must not open ``url``, or ``None`` when it may.

    Two refusals, both read from what redis-py *resolved* rather than the URL's
    text — a ``?db=`` query parameter overrides the path, and a unix-socket URL
    has neither host nor path to inspect (CR #1). Building the pool dials nothing.

    **A host that is not loopback** (#132). The db-0 refusal alone admitted
    ``broker:6379/15``, which connected and authenticated before ``SELECT 15``
    failed: a client in co-broker's ``CLIENT LIST`` and, for ``replicator``,
    which holds no ``+select``, a ``NOPERM`` entry in the ``ACL LOG`` its operator
    reads as evidence (CannObserv/broker#48). A unix socket is on this host by
    construction. A non-loopback scratch server, if one is ever wanted, is a
    separate opt-in under its own name that cannot be co-broker — not a widening
    of this one.

    **db 0.** It carries the live ``content.fetch`` stream on any server shaped
    like the broker. Missing means 0 — redis-py's own default.

    Neither message echoes the URL, and nor does the fixture's skip: the one
    most likely refused is the one carrying a broker password.
    """
    kwargs = ConnectionPool.from_url(url).connection_kwargs
    host = kwargs.get("host")
    if host is not None and not _is_loopback(host):
        return (
            f"REPLICATOR_TEST_REDIS_URL host {host!r} is not loopback (#132) — "
            f"run a scratch valkey-server on localhost (docs/TESTING.md)"
        )
    db = kwargs.get("db", 0)
    if db == 0:
        return "REPLICATOR_TEST_REDIS_URL resolves to db 0, the live stream's database (#90)"
    return None


def _redis_target_label(client: Redis) -> str:
    """Where ``client`` points, without the credential the URL may carry (#132 CR #2)."""
    kwargs = client.connection_pool.connection_kwargs
    if kwargs.get("path"):
        return kwargs["path"]
    return f"{kwargs.get('host') or 'localhost'}:{kwargs.get('port', 6379)}"


def _is_loopback(host: str) -> bool:
    if host.lower() in LOOPBACK_HOSTNAMES:
        return True
    try:
        return ipaddress.ip_address(host).is_loopback
    except ValueError:
        return False


@pytest.fixture(scope="session")
async def real_redis() -> AsyncGenerator:
    """A live Redis client on a scratch database — ``@pytest.mark.integration`` only.

    Some properties are about *when* Redis acts, not what state results, and
    fakeredis diverges on exactly those (GH #3). Those assertions need the real
    server — a scratch ``valkey-server``, since the production broker's ACL refuses
    these tests (CannObserv/broker#2) and its only database is the one refused
    below (CannObserv/broker#5).

    **Never db 0, and never off this host** — ``redis_target_refusal`` says why
    for each, before anything is dialled (#90, #132). Tests using this fixture
    confine themselves to scratch stream keys as well — the guards are the
    backstop, not the plan. Point ``REPLICATOR_TEST_REDIS_URL`` elsewhere to use
    another loopback server.

    Skips rather than fails when no broker answers, so ``-m integration`` stays
    runnable off the VM — but an *authentication* failure is a misconfiguration,
    not an absent broker, and is re-raised so it can never masquerade as a clean
    skip (CR #9).

    Session-scoped: the connection and the leftover sweep are per-run work, not
    per-test (CR #12). It is still lazy — the default suite never requests it,
    so no connection is opened when the marker is deselected.
    """
    url = os.environ.get("REPLICATOR_TEST_REDIS_URL", DEFAULT_TEST_REDIS_URL)
    refusal = redis_target_refusal(url)
    if refusal:
        pytest.fail(refusal)
    client = Redis.from_url(url)

    try:
        # execute_command rather than ping(): redis-py types ping()'s return as
        # the sync/async union, which `ty` reports as a non-awaitable.
        await client.execute_command("PING")
    except (AuthenticationError, AuthorizationError):
        # Both subclass redis's ConnectionError, so they must be caught first —
        # a narrowed `except` alone would still swallow them into a skip.
        await client.aclose()
        raise
    except (RedisConnectionError, RedisTimeoutError, OSError) as exc:
        await client.aclose()
        pytest.skip(f"live Redis unavailable at {_redis_target_label(client)}: {exc}")

    try:
        await _expire_leftovers(client)
        yield client
    finally:
        await client.aclose()


async def _expire_leftovers(client: Redis) -> None:
    """Bound the lifetime of scratch keys an abnormally-terminated run left behind.

    Teardown deletes what a passing test made; a SIGKILL between the two leaks a
    stream onto the shared broker forever (CR #5). Expiring rather than deleting
    keeps this safe to run while another session's tests are in flight.
    """
    async for key in client.scan_iter(match="replicator.itest.*"):
        await client.expire(key, LEFTOVER_TTL_SECONDS)


@pytest.fixture
def gcs_permanent_bucket(request) -> str:
    """The provisioned permanent-store test bucket, for a ``@pytest.mark.gcs`` test (#114)."""
    assert request.node.get_closest_marker("gcs"), "gcs_permanent_bucket requires @pytest.mark.gcs"
    bucket = resolve_test_permanent_bucket(os.environ)
    if not bucket:
        pytest.skip(f"{TEST_PERMANENT_BUCKET_ENV} is unset — no permanent-store bucket (#114)")
    return bucket
