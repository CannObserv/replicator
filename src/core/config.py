"""Application settings via pydantic-settings.

Single source of env access — no other module calls ``os.environ.get()`` for
runtime configuration.

Env files (``/etc/replicator/.env``, repo ``.env``) are loaded by systemd or the
developer before launch — never by this module.

Replicator-owned settings carry the ``REPLICATOR_`` prefix so they never collide
with a sibling service's variables — the archiver/watcher/notifier convention, kept
from when all four shared one VM (#88). ``BUILD_ID`` is deliberately unprefixed: it
is stamped generically by the systemd unit's ``ExecStartPre``.
"""

from functools import lru_cache
from pathlib import Path
from typing import Literal

from co_core.pure.adapters.bus import streams
from co_core.pure.util.blobstore import DEFAULT_PREFIX
from pydantic import Field, field_validator, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

# This service's segment in every consumer-group name it owns. One constant rather
# than the literal at each ``group_name`` call: the two groups are the same
# service, and a typo in one of two spellings creates a second real group at
# ``ensure_group`` rather than failing.
SERVICE_NAME = "replicator"

# Also the default of ``build_replicate_handler``'s ``write_timeout_seconds``,
# which imports it from here rather than repeating it (CR #43, #46): one number
# with two spellings drifts into two numbers, and the handler's default is what a
# directly-constructed handler gets while the field below is what the worker gets.
DEFAULT_WRITE_TIMEOUT_SECONDS = 120

# The object store's per-operation timeout. Once imported by the in-repo store so
# a directly constructed one and the worker's agreed by construction (CR #8); the
# store is co-core's since #114 and carries its own default of the same value,
# but the worker still passes this one explicitly — it is the number in the
# unit's shutdown budget, and the setting below is what an operator tunes.
DEFAULT_BLOB_TIMEOUT_SECONDS = 30.0

# The two prefixes inside ``REPLICATOR_CAPTURE_BUCKET`` (#189). **Constants, not
# settings**, because the provisioning repeats each one somewhere this process
# cannot see: ``temp/`` is the lifecycle rule's ``matchesPrefix`` and the IAM
# condition that grants the temp tier's ``update``; ``blobs`` is co-core's
# ``DEFAULT_PREFIX``, so a kept capture is ``gcs_uri(bucket, digest)`` — the
# persist contract's rule — and Archiver derives it that way. A knob would be a
# second place to disagree with each (``permanent_bucket``'s argument, twice).
CAPTURE_TEMP_PREFIX = "temp"
CAPTURE_KEPT_PREFIX = DEFAULT_PREFIX


class Settings(BaseSettings):
    """Runtime configuration."""

    model_config = SettingsConfigDict(extra="ignore")

    # The broker is cluster infrastructure on its own node (co-broker); this is a client URL.
    # The default matches scripts/check_redis_floor.sh so the startup floor
    # guard checks the same broker the worker will actually connect to.
    redis_url: str = Field(
        default="redis://localhost:6379/0", validation_alias="REPLICATOR_REDIS_URL"
    )

    # Which backend holds the fetched bytes, and therefore what scheme
    # ``blob_available.blob_uri`` carries (#7).
    #
    # **``local`` is the compiled-in default and stays that way — permanently, not
    # until some later flip** (decided 2026-08-20). Two separate reasons, and the
    # second outlives the first:
    #
    # 1. A default that moved with the code would deploy a *cluster* decision. A
    #    `file://` URI makes every consumer share this host, and a worker that
    #    started announcing `gs://` before its consumers could read it would put
    #    every watched item into re-fetch-until-capped against live origins
    #    (CannObserv/watcher#275). One repo's merge must not be able to do that.
    # 2. The object store needs a bucket, a lifecycle rule and two IAM grants
    #    that no checkout carries. `local` is the only backend that works from a
    #    fresh clone with nothing provisioned, which makes it the right default
    #    for every test run, every dev worker, and every CI job — the population
    #    that is *always* larger than the production deployments.
    #
    # So the production posture lives in ``/etc/replicator/.env``, where a
    # deployment's configuration belongs, and the repo keeps the default that is
    # correct with nothing set up. ``tests/test_boundaries.py`` pins it.
    #
    # A Literal rather than a free string: a typo that fell back to a working
    # backend would be a silent misconfiguration, and the failure it produces —
    # blobs written where nobody looks — has no local symptom.
    blob_backend: Literal["local", "gcs"] = Field(
        default="local", validation_alias="REPLICATOR_BLOB_BACKEND"
    )

    # The bucket the ``gcs`` backend writes temp blobs into. Empty is legal only
    # while the backend is ``local`` — the validator below refuses the pairing
    # that would otherwise announce ``gs:///<key>``.
    #
    # Deliberately **not** the replication bucket. These are arbitrary bytes from
    # arbitrary origins held for days, and the destination for permanent
    # artifacts is grant-restricted precisely so nothing can delete from it —
    # which is the opposite of what a temp store needs. Separate bucket, separate
    # lifecycle rule, separate grant.
    blob_bucket: str = Field(default="", validation_alias="REPLICATOR_BLOB_BUCKET")

    # Key prefix inside that bucket. Normalized to carry no leading or trailing
    # slash, because it is joined into an object key and a stray one produces
    # either ``//`` or a key rooted somewhere ``uri_for`` would not derive — and
    # ``uri_for`` is what the replicate guard compares a message's ``blob_uri``
    # against (T3a). A prefix that round-trips differently through the two is a
    # refusal of a blob this store really did mint.
    blob_prefix: str = Field(default="blobs", validation_alias="REPLICATOR_BLOB_PREFIX")

    # The permanent content-addressed store (#114): ``gs://<bucket>/blobs/<sha256>.bin``,
    # a second source the replicate handler may read a ``blob_uri`` from, so a
    # publication can follow a persist weeks after the fetch. Empty reads no
    # permanent store. Host configuration rather than an alias, like the temp
    # bucket, and read under **any** backend: persisted bytes live in GCS either
    # way. Its prefix is the store's default, not ``blob_prefix``, on purpose:
    # readers derive the location with co-core's ``gcs_uri(bucket, digest)``, whose
    # default it is too, and a second knob would be a second place to disagree.
    permanent_bucket: str = Field(default="", validation_alias="REPLICATOR_PERMANENT_BUCKET")

    # The captures bucket (#189, archiver#380 D4): every capture byte, temp under
    # ``temp/`` and kept under ``blobs/``, and never a raw blob. Archiver is granted
    # to read this bucket and no other, which is why it is a third bucket and not a
    # prefix in either of the two above. Empty means no captures family: required
    # by the validators below wherever a capture would otherwise land, or be kept,
    # beside raw bytes. Read under any backend, like ``permanent_bucket``.
    capture_bucket: str = Field(default="", validation_alias="REPLICATOR_CAPTURE_BUCKET")

    # How long one object-store operation may block before it gives up. A
    # setting rather than a constant in the store (CR #8) for the reason every
    # other timeout here is one: it is a property of this host's link to the
    # provider, and `src/core/config.py` is the single source of env access.
    #
    # **It lands directly in the unit's shutdown budget.** Storage runs inside
    # `asyncio.to_thread`, which puts it beyond cancellation, so SIGTERM waits it
    # out exactly as it waits out an in-flight sweep — which is why 30 s and not
    # the fetch ceiling's 120: `TimeoutStopSec` has to cover a poll, a pacing
    # sleep, the slowest fetch *and* this, and `tests/test_deploy.py` now asserts
    # the sum (CR #5).
    blob_timeout_seconds: float = Field(
        default=DEFAULT_BLOB_TIMEOUT_SECONDS,
        gt=0,
        validation_alias="REPLICATOR_BLOB_TIMEOUT_SECONDS",
    )

    # Temp-storage root for the local-filesystem blob backend. "Temporary" means
    # the bytes live long enough for durable replication to collect them — see
    # the retention settings below for how long that is and who decided.
    #
    # Absolute, and the unit's own StateDirectory= (#151). The service runs a
    # read-only release, so a relative default would resolve inside it and the
    # first local-backend store would fail EACCES at runtime. Production sets this
    # anyway and runs the gcs backend; a dev run that wants its own tree sets it.
    blob_dir: Path = Field(
        default=Path("/var/lib/replicator/blobs"), validation_alias="REPLICATOR_BLOB_DIR"
    )

    # How long a blob survives after it was last referenced. Measured from mtime,
    # which the store refreshes on the short-circuit path, so a re-fetch of
    # unchanged bytes restarts the clock — the fact announcing a blob is never
    # pointing at one already partway through its TTL.
    #
    # The number cannot be derived here: it has to exceed the consumption latency
    # of whoever reads content.blobs, which is archiver's or watcher's to state
    # (archiver#118). Seven days is deliberately far above any plausible answer
    # rather than a measured figure, so the open question is a confirmation
    # rather than a blocker. Raise it if a consumer says it needs longer.
    #
    # Bounded since #28 made it arithmetic rather than only a comparison: the
    # handler publishes ``stored_at + blob_ttl_seconds`` as blob_expires_at, and
    # an unbounded float makes that addition raise OverflowError *after* the
    # bytes are stored — not a transient error, so the command walks the delivery
    # ceiling into the DLQ and leaves its blob behind as an orphan. The ceiling is
    # ten years: far past any retention anyone would ask for, and far short of
    # what datetime arithmetic refuses (CR #7).
    blob_ttl_seconds: float = Field(
        default=7 * 24 * 60 * 60,
        gt=0,
        le=10 * 365 * 24 * 60 * 60,
        validation_alias="REPLICATOR_BLOB_TTL_SECONDS",
    )

    # How often the sweep walks the tree. Also the staleness bound on the
    # measured byte total the ceiling reads — between sweeps that number is the
    # byte path's own running estimate.
    blob_sweep_interval_seconds: float = Field(
        default=900.0, validation_alias="REPLICATOR_BLOB_SWEEP_INTERVAL_SECONDS"
    )

    # How long a `.tmp` in the blob tree may live before the sweep treats it as
    # debris. Deliberately unrelated to the TTL and far shorter: a temporary
    # exists only across a single write, so anything older is what a SIGKILL
    # mid-store left behind. Still an hour rather than seconds, because reaping
    # a live one makes the writer's os.replace fail with ENOENT and dead-letters
    # a command whose bytes were fine.
    #
    # Also how long an empty shard directory is left (#159): the store makes its
    # shard before its temporary, so a fresh empty one is a writer's, and the
    # local store's single retry relies on the shards it remakes being inside
    # this grace.
    blob_temp_grace_seconds: float = Field(
        default=3_600.0, validation_alias="REPLICATOR_BLOB_TEMP_GRACE_SECONDS"
    )

    # Ceiling on everything the blob tree holds. A TTL alone does not bound disk
    # — a burst fills it well inside any retention window — and the host's disk
    # is shared with its dev workspace, so filling it stops more than the worker.
    #
    # Crossing it does NOT shorten the TTL. Reaping a blob a consumer has been
    # promised would convert a local disk problem into a blob_uri that cannot be
    # opened in another repo, with no local symptom. The byte path stops fetching
    # instead, transiently, so commands wait on the bus until space frees.
    #
    # 2 GiB against the host's headroom: far more than a TTL's worth of the live
    # stream — 58 blobs, 7.8 MB, in the 7 days to 2026-09-13 — and well short of
    # an outage.
    blob_max_total_bytes: int = Field(
        default=2 * 1024 * 1024 * 1024, validation_alias="REPLICATOR_BLOB_MAX_TOTAL_BYTES"
    )

    # content.fetch carries command semantics => exactly one consumer group
    # cluster-wide, with competing consumers inside it.
    #
    # **Derived, not spelled** (cannobserv#384, co-core v0.13.1). The convention is
    # `<service>.<stream-suffix>`, and it is co-core's to define — a literal here
    # would be a second copy of a rule this repo does not own, free to drift the
    # way the cluster's group naming already drifted once. Evaluates to
    # "replicator.fetch", the name live on the broker, so this is a no-op today and
    # a tripwire tomorrow: a convention change arrives with the wheel and fails a
    # test, rather than reaching `ensure_group` and creating a *new empty group*
    # beside the real one for the worker to read nothing from.
    consumer_group: str = Field(
        default=streams.group_name(streams.CONTENT_FETCH, SERVICE_NAME),
        validation_alias="REPLICATOR_CONSUMER_GROUP",
    )
    # The fetch group's consumer-name **override**, unset on every host — the name
    # itself is derived from the group at the wiring seam (#77).
    #
    # It was host-derived (``replicator@{gethostname()}``), which is a leak with no
    # symptom until it fires: a consumer registration persists until an explicit
    # ``XGROUP DELCONSUMER`` that nothing calls, so every hostname change minted a
    # fresh registration and abandoned the old one along with its PEL — reclaimable
    # only by an ``XAUTOCLAIM`` at ``min_idle_time``. Archiver reached seven
    # registrations on the production broker, six of them dead (archiver#156).
    #
    # Derivation cannot live here as a field default: it needs the *group*, and the
    # group is not known until the reader is wired.
    #
    # Set it to give a *second* member of the fetch group its own PEL (slot ``-2``
    # upward), or to keep a dev worker's registration off the service's — the
    # documented way to test a branch on this VM. Two workers sharing a name share
    # a PEL, which makes independent ``claim_stale`` recovery impossible.
    consumer_name: str | None = Field(default=None, validation_alias="REPLICATOR_CONSUMER_NAME")

    # How long a poll blocks waiting for a new message. Bounds worst-case
    # shutdown latency: SIGTERM is checked between polls, and a blocking
    # XREADGROUP is left to expire rather than cancelled mid-flight, so
    # systemd's TimeoutStopSec must exceed this plus the handler's budget.
    read_block_ms: int = Field(default=5_000, validation_alias="REPLICATOR_READ_BLOCK_MS")

    # Minimum spacing between two requests to the same host — the interim
    # politeness default (#12), replacing the limiter Watcher stops exercising
    # the moment its fetch path becomes a publish path (watcher#245).
    #
    # 1.0 s is Watcher's own DEFAULT_MIN_INTERVAL, chosen precisely because it
    # invents nothing: the *numbers* are the issuer's under the boundaries
    # charter, and until the policy stream carries them the least-wrong value is
    # the one the cluster already commits to. Enforcement is mechanism and
    # belongs here; this default is a stand-in for a decision, not the decision.
    #
    # 0 disables pacing: an operator escape hatch, and the value the pacer's own
    # unit tests pin. A deployment setting it is choosing no politeness at all.
    #
    # Capped at an hour (CR #8). Past that the mechanism is the wrong one rather
    # than a stricter setting of the right one: the command parks and re-parks
    # for an hour of reclaim cycles, never dead-letters (transient failures are
    # exempt from the delivery ceiling), and the issuer's own reaper — the
    # backstop the contract requires precisely because silence carries no
    # cause — will have concluded loss long before. A fat-fingered extra zero
    # should fail at startup, not become a black hole that reads as healthy.
    min_host_interval_seconds: float = Field(
        default=1.0, ge=0, le=3600, validation_alias="REPLICATOR_MIN_HOST_INTERVAL_SECONDS"
    )

    # start_id applies only at group *creation* — once replicator.fetch exists
    # this value is inert, and switching to "0" (drain the backlog) additionally
    # needs a manual XGROUP SETID. Kept configurable so the eventual change is a
    # config edit rather than a code change.
    # The second command stream's group (#29). Separate from consumer_group
    # because the two streams are separate command queues: one group per stream,
    # competing consumers within each.
    #
    # **Not because a shared name would cross their PELs — it would not** (CR
    # round 2). A group is identified by (stream key, group name), so one name on
    # both streams is two unrelated groups with separate pending-entry lists;
    # `test_a_group_name_is_scoped_to_its_stream` pins that against a live broker.
    # `_the_command_groups_stay_distinct` still refuses the collision, for the
    # narrower reason recorded there: the consumer-name override is keyed by group.
    replicate_consumer_group: str = Field(
        default=streams.group_name(streams.CONTENT_REPLICATE, SERVICE_NAME),
        validation_alias="REPLICATOR_REPLICATE_CONSUMER_GROUP",
    )
    # The replicate group's override, paired with its group exactly as the fetch
    # pair above (CR round 1). One override per group and not one per *process*:
    # a single name applied to both loops registered a ``replicator-fetch-…``
    # consumer inside ``replicator.replicate``, so the name misstated its own
    # group — the defect class #77 exists to remove, reintroduced through the one
    # path the docs tell a developer to take. The names stayed distinct, so
    # nothing shared a PEL; it was ``XINFO`` that lied.
    replicate_consumer_name: str | None = Field(
        default=None, validation_alias="REPLICATOR_REPLICATE_CONSUMER_NAME"
    )

    # The third command stream's group and override (#114 step 6), for the reasons
    # the replicate pair above has them.
    persist_consumer_group: str = Field(
        default=streams.group_name(streams.CONTENT_PERSIST, SERVICE_NAME),
        validation_alias="REPLICATOR_PERSIST_CONSUMER_GROUP",
    )
    persist_consumer_name: str | None = Field(
        default=None, validation_alias="REPLICATOR_PERSIST_CONSUMER_NAME"
    )

    # Whether this worker consumes ``content.persist`` at all (#114 step 6).
    # **Off by default, and an operator act to turn on**, for a reason beyond
    # caution: the loop creates its consumer group at boot, and ``XGROUP CREATE``
    # is the one broker refusal that does not retry. On a broker that has not yet
    # granted the stream (CannObserv/broker#64) a default-on loop would stop the
    # whole worker, fetch included. Requires ``permanent_bucket``: persisting needs
    # somewhere to write.
    persist_enabled: bool = Field(default=False, validation_alias="REPLICATOR_PERSIST_ENABLED")

    # The fourth command stream (#138): render a page, store the image. Off by
    # default for persist's reason, and for the host's: the pinned browser has to
    # be installed first, which the deploy does (docs/DEPLOYMENT.md#the-headless-shell-228).
    capture_enabled: bool = Field(default=False, validation_alias="REPLICATOR_CAPTURE_ENABLED")
    capture_consumer_group: str = Field(
        default=streams.group_name(streams.CONTENT_CAPTURE, SERVICE_NAME),
        validation_alias="REPLICATOR_CAPTURE_CONSUMER_GROUP",
    )
    capture_consumer_name: str | None = Field(
        default=None, validation_alias="REPLICATOR_CAPTURE_CONSUMER_NAME"
    )
    # Bounds the navigation's first response, `load`, and the wait condition, each.
    # The whole render, launch to screenshot, sits inside max_fetch_seconds, so the
    # stop budget gains no term (#138 design, "Stop budget"). Three of them fit inside it.
    capture_max_wait_seconds: float = Field(
        default=30.0,
        gt=0,
        allow_inf_nan=False,
        validation_alias="REPLICATOR_CAPTURE_MAX_WAIT_SECONDS",
    )
    # The browser cgroup's memory.max. The spike's longest page peaked at 768 MiB;
    # over the cap the kernel group-kills the browser and the worker lives. The
    # floor is where the shell stops starting at all.
    capture_memory_max_bytes: int = Field(
        default=1536 * 1024 * 1024,
        ge=256 * 1024 * 1024,
        validation_alias="REPLICATOR_CAPTURE_MEMORY_MAX_BYTES",
    )
    # Off is the dev escape: a run outside the delegated unit has no cgroup to
    # give the browser, so it renders uncapped. Never off on a host.
    capture_cgroup: bool = Field(default=True, validation_alias="REPLICATOR_CAPTURE_CGROUP")
    # A content.fetch command's render="browser" mode (#63): the same renderer, the same
    # cgroup, one browser at a time across both. Off by default for capture's reason.
    # Off, or with a browser that failed its boot preflight, a browser command is parked
    # in the PEL, never fetched over HTTP. Its waits use capture_max_wait_seconds.
    browser_fetch_enabled: bool = Field(
        default=False, validation_alias="REPLICATOR_BROWSER_FETCH_ENABLED"
    )
    # Where `playwright install chromium-headless-shell` put the pinned shell.
    playwright_browsers_path: Path = Field(
        default=Path("/var/lib/replicator/ms-playwright"),
        validation_alias="REPLICATOR_PLAYWRIGHT_BROWSERS_PATH",
    )

    # The fifth command stream (#362): fetch a hearing's media once, keep each output.
    # Off by default for persist's and capture's reason: the group is created at boot,
    # and a broker that does not grant `content.media` yet (broker#185) would stop the
    # worker. Requires `permanent_bucket`, where the analysis copy goes.
    media_enabled: bool = Field(default=False, validation_alias="REPLICATOR_MEDIA_ENABLED")
    media_consumer_group: str = Field(
        default=streams.group_name(streams.CONTENT_MEDIA, SERVICE_NAME),
        validation_alias="REPLICATOR_MEDIA_CONSUMER_GROUP",
    )
    media_consumer_name: str | None = Field(
        default=None, validation_alias="REPLICATOR_MEDIA_CONSUMER_NAME"
    )
    # Media commands in flight per worker (#370): N consumers, `replicator-media-1`..`-N`,
    # sharing one fetcher. Boot clamps it to what the scratch disk holds, never below 1.
    # Lowering it strands a dropped consumer's entries for one reclaim idle.
    media_concurrency: int = Field(
        default=1, ge=1, le=8, validation_alias="REPLICATOR_MEDIA_CONCURRENCY"
    )
    # The per-command deadline, claim to fact (#362 pre-flight). broker#185's undelivered
    # threshold (2x this, plus an hour), its pending-age one (that, plus the idle below
    # and 2x this) and archiver#662's reaper horizon (> 3x this, plus the idle) are sized
    # from it: moving it is a message to both.
    media_max_seconds: float = Field(
        default=14_400.0,
        gt=0,
        allow_inf_nan=False,
        validation_alias="REPLICATOR_MEDIA_MAX_SECONDS",
    )
    # The media group's reclaim idle. Replicator holds no `+xclaim` to heartbeat a
    # running entry, so the idle has to outlast the deadline or a second consumer would
    # take a command still being worked. A restart doesn't wait it out: the media loop
    # reads its own pending entries at boot (#371). Another worker's crash still does.
    # Moving it is a message to broker and Archiver too, as the deadline's is.
    media_claim_min_idle_ms: int = Field(
        default=15_000_000, gt=0, validation_alias="REPLICATOR_MEDIA_CLAIM_MIN_IDLE_MS"
    )
    # The media ceiling, per fetched file (archiver#410 §5). 12 GiB is ~10.3 h of TVW video
    # at the 1.256 GB/h measured on the first TVW command, and a command holds ~1.07x its
    # video on scratch (#362 pre-flight, correction 1); the 60 GiB root fits it at N=2.
    # That command fetched at ~11 Mbit/s and uploaded at >= ~45, so an 8 h hearing projects
    # to ~2.6-2.8 h inside the unchanged 4 h deadline. One sample: #372 tracks the first
    # long one, and a slower origin fails deadline_exceeded, not media_too_large.
    media_max_bytes: int = Field(
        default=12 * 1024**3, ge=1024**2, validation_alias="REPLICATOR_MEDIA_MAX_BYTES"
    )
    # Kept free on the scratch filesystem beyond a download's announced size. A
    # shortfall is transient: the command waits for room, nothing closes. This is what
    # keeps root under the disk sensor's 84% line, so it is at least 16% of df's total
    # (used + available): 9.67 GB on the 60 GiB root, measured 2026-12-20 (#372).
    media_disk_reserve_bytes: int = Field(
        default=10 * 1024**3, ge=0, validation_alias="REPLICATOR_MEDIA_DISK_RESERVE_BYTES"
    )
    # One directory per command, kept across a stop for its resume and reaped at boot past
    # the deadline plus the reclaim idle (#371). Under the unit's StateDirectory=.
    media_scratch_dir: Path = Field(
        default=Path("/var/lib/replicator/media"), validation_alias="REPLICATOR_MEDIA_SCRATCH_DIR"
    )
    # One file per held host (archiver#410 §7), read by fetch and capture too (#390), media
    # on or off: written by media on Invintus's 429, 503 or API 403,
    # or YouTube's bot challenge or 429 (#384); removed only by an operator, though a
    # 429's or 503's ends by itself (#446). Host state, so it outlives a restart.
    media_holds_dir: Path = Field(
        default=Path("/var/lib/replicator/media-holds"),
        validation_alias="REPLICATOR_MEDIA_HOLDS_DIR",
    )
    # The Gate B seed index (#362 §8), written by scripts/import_gate_b.py. Unset: no
    # analysis copy is adopted, every one is encoded.
    media_seed_index_file: Path | None = Field(
        default=None, validation_alias="REPLICATOR_MEDIA_SEED_INDEX_FILE"
    )
    # One resumable-upload chunk. Each is one request inside REPLICATOR_BLOB_TIMEOUT_SECONDS,
    # and the stop is checked between them, which is what keeps a large upload inside
    # TimeoutStopSec. GCS takes only multiples of 256 KiB.
    media_upload_chunk_bytes: int = Field(
        default=16 * 1024 * 1024,
        ge=256 * 1024,
        multiple_of=256 * 1024,
        validation_alias="REPLICATOR_MEDIA_UPLOAD_CHUNK_BYTES",
    )

    # Where the alias table lives, or None on a host that does not replicate.
    #
    # A *path*, not the table itself: the provisioned set is host state, which
    # puts it in the charter's env channel, but it is a table and one
    # REPLICATOR_* variable per alias per field is a shape env does not hold. The
    # contract's phrase is "env-referenced host config" (T2), and this is that.
    #
    # Unset is the safe default, and every host's state until an operator
    # writes the table (this VM's until #86): nothing provisioned means every
    # replicate command is refused, so enabling
    # replication is an explicit operator act rather than a consequence of a
    # message arriving (T5).
    replication_aliases_file: Path | None = Field(
        default=None, validation_alias="REPLICATOR_REPLICATION_ALIASES_FILE"
    )

    # Where the fetch credential table lives, or None on a host that sends none
    # (#216). The alias table's shape and reasoning: a path in env, a table in the
    # file, each value in a file of its own (src/worker/credentials.py). Unset is
    # the safe default: every command carrying credential_headers is refused
    # credential_unknown, so sending a credential is an operator act on the host.
    fetch_credentials_file: Path | None = Field(
        default=None, validation_alias="REPLICATOR_FETCH_CREDENTIALS_FILE"
    )

    # How long one conditional create may run before the provider gives up.
    #
    # Surfaced rather than inherited (CR #38): the SDK's own default is 120s and
    # nobody chose it. The number matters for the same reason the fetch timeout
    # does — a hung write holds its PEL entry for the whole window, and on the
    # write side that window is also how long a large blob has to reach a
    # permanent store over whatever link this host has.
    replicate_write_timeout_seconds: int = Field(
        default=DEFAULT_WRITE_TIMEOUT_SECONDS,
        gt=0,
        validation_alias="REPLICATOR_REPLICATE_WRITE_TIMEOUT_SECONDS",
    )

    consumer_start_id: str = Field(default="$", validation_alias="REPLICATOR_CONSUMER_START_ID")

    # How long a pending entry must sit untouched before another worker may
    # reclaim it. This is also the retry cadence: a transiently-failed message
    # is left unacked and comes back through the same claim_stale path, so
    # crash recovery and retry are one mechanism, not two.
    claim_min_idle_ms: int = Field(default=60_000, validation_alias="REPLICATOR_CLAIM_MIN_IDLE_MS")

    # Delivery ceiling for failures the loop could not classify (a handler bug,
    # say) before they are dead-lettered. Read from XPENDING's delivery counter,
    # which only advances on a claim_stale reclaim — so this is a ceiling in
    # *time* (attempts x claim_min_idle_ms), not in retries. Transient failures
    # are exempt; deterministic ones dead-letter on the first failure without
    # ever reaching it. An unreadable counter retries rather than closing, so
    # this fires only while the broker grants XPENDING — since broker#39; never
    # before it (#103).
    max_delivery_attempts: int = Field(
        default=5, validation_alias="REPLICATOR_MAX_DELIVERY_ATTEMPTS"
    )

    # Backoff for a poll cycle that raised — a broker outage, not a bad message —
    # and, since #133, for boot's broker calls (`retry_at_boot`). Escalates
    # base * 2**(n-1) to the cap so a down Redis is not hammered.
    error_backoff_base_seconds: float = Field(
        default=1.0, validation_alias="REPLICATOR_ERROR_BACKOFF_BASE_SECONDS"
    )
    error_backoff_max_seconds: float = Field(
        default=30.0, validation_alias="REPLICATOR_ERROR_BACKOFF_MAX_SECONDS"
    )

    # Consecutive failed cycles before the loop stops absorbing and re-raises;
    # boot's broker calls give up at the same count (#133).
    # The backoff must not turn "dies on every blip" into "never dies at all": a
    # worker that cannot reach Redis looks alive to systemd (nothing exits, so
    # Restart=on-failure never fires) while doing no work, and a permanently
    # wrong REPLICATOR_REDIS_URL would fail silently forever. At the escalating
    # cadence the default is ~8 minutes of continuous failure — long enough to
    # ride out a broker restart, short enough that a misconfiguration surfaces
    # via a real restart, which also re-runs the Redis floor check. The unit's
    # StartLimitIntervalSec is sized against this; changing one means revisiting
    # the other.
    max_consecutive_cycle_failures: int = Field(
        default=20, validation_alias="REPLICATOR_MAX_CONSECUTIVE_CYCLE_FAILURES"
    )

    # Lifetime of the per-command_id dedupe key. Redelivery is bounded by the
    # PEL, which is unbounded in principle, so no TTL is provably sufficient:
    # a day covers any realistic outage, costs one small key per command, and
    # expiry degrades to a re-run that content-addressed storage absorbs.
    dedupe_ttl_seconds: int = Field(
        default=86_400, validation_alias="REPLICATOR_DEDUPE_TTL_SECONDS"
    )

    # Ceiling on a single fetched body. A storage guard, and since #104 a memory
    # one: the co-core fetch driver reads the whole response into memory before
    # returning it (httpx `response.content`), so the worker's fetch client counts
    # each body on the wire and stops reading at this many bytes
    # (`src.worker.egress.BodyCeilingTransport`) — refusing a 2xx `too_large`,
    # cutting any other status short. The handler still measures the *decoded*
    # body before storing it, which is the only check a compressed one gets. What
    # it buys besides is a bound on what reaches the blob directory, on a disk
    # the host shares with its dev workspace. 64 MiB is far above any observed
    # page and far below the host's headroom.
    max_blob_bytes: int = Field(
        default=64 * 1024 * 1024, validation_alias="REPLICATOR_MAX_BLOB_BYTES"
    )

    # Ceiling on a command's own timeout_seconds (#11). Not a default — an
    # omitted field still gets the fetch driver's 30s — but the most an issuer
    # may ask for.
    #
    # A setting rather than a constant because the right value depends on the
    # corpus, which is the argument for the field existing at all: small JSON
    # endpoints and slow PDF-serving portals have no one right timeout.
    #
    # It is a guard, not a preference. The consume path reads count=1 and
    # processes serially, so one command's timeout is a lien on every other
    # command in the group — an unbounded value parks the whole worker.
    #
    # Per operation, not per fetch: httpx applies it to the connect, and to each
    # read separately. What bounds a whole fetch, and what the unit's
    # TimeoutStopSec is sized against, is max_fetch_seconds below (#104), which
    # may not be set under this.
    #
    # Bounded like every other duration here, and load-bearing twice over
    # (CR 10). `nan` disarms this ceiling itself — every comparison against it is
    # false, so `_request_timeout` accepts whatever a command asks for — and
    # since max_fetch_seconds derives from this when unset, `inf` derives a
    # whole-fetch deadline of `inf`, which asyncio.timeout accepts and never
    # fires. Both boot silently; both are refused here instead.
    max_fetch_timeout_seconds: float = Field(
        default=120.0,
        gt=0,
        allow_inf_nan=False,
        validation_alias="REPLICATOR_MAX_FETCH_TIMEOUT_SECONDS",
    )

    # Ceiling on one fetch's whole wall time (#104): the guard's resolve, every
    # connect, every redirect hop and every read, together. The number above is
    # not one — httpx applies a timeout per *operation*, so a body trickling in
    # under the read timeout, or a chain of hops each inside it, ran as long as
    # the origin liked, and the stop budget summed a term nothing enforced.
    #
    # The operator's, not the issuer's: a command's timeout_seconds keeps the
    # per-operation meaning it always had, and this is the lien the serial consume
    # path can carry for any one command. Exceeding it is transient, like any
    # timeout — the command retries at the reclaim cadence — so a corpus with
    # fetches genuinely longer than this needs it raised, and TimeoutStopSec with
    # it (tests/test_deploy.py sums it).
    #
    # Never under max_fetch_timeout_seconds: a command may ask for any
    # per-operation timeout up to that, and one this ceiling could cut short is
    # the clamp #11 refuses to apply silently. Held two ways, and the split is
    # what keeps a deploy from breaking an env file that was valid before this
    # variable existed (CR 1). **Unset, it is derived** — the larger of this
    # default and the per-operation ceiling — so a host that raised only
    # REPLICATOR_MAX_FETCH_TIMEOUT_SECONDS keeps booting and keeps the fetches it
    # allowed. **Set under it, it is refused**, because that is an operator
    # naming two numbers that contradict each other.
    max_fetch_seconds: float = Field(
        default=120.0, gt=0, allow_inf_nan=False, validation_alias="REPLICATOR_MAX_FETCH_SECONDS"
    )

    # The destination guard's range table (#89's decision, #95). What a fetch may
    # not reach *from this host* — the config taxonomy's first row, facts about
    # this host, which is why it is env rather than compiled in.
    #
    # A plain string, split below, rather than a `tuple[str, ...]`: pydantic-
    # settings reads a list-annotated field as JSON, and the operator's line in
    # /etc/replicator/.env would then be a quoted JSON array in a file systemd
    # reads — a spelling nobody gets right the first time and whose failure is a
    # worker that will not boot.
    #
    # `None` — the variable unset — means the compiled deny set in
    # `src.worker.egress`, never an empty one. The table has one home; this
    # field only says whether an operator replaced it.
    blocked_destinations: str | None = Field(
        default=None, validation_alias="REPLICATOR_BLOCKED_DESTINATIONS"
    )

    log_level: str = Field(default="INFO", validation_alias="REPLICATOR_LOG_LEVEL")

    # Stamped by the systemd unit's ExecStartPre; "dev" outside systemd.
    build_id: str = Field(default="dev", validation_alias="BUILD_ID")

    @property
    def blocked_destination_cidrs(self) -> tuple[str, ...] | None:
        """The operator's range table, or ``None`` for the compiled deny set.

        The CIDRs are *not* parsed here — ``src.worker.egress.blocked_networks``
        does that, at boot, before the consumer group is joined, so a typo is a
        worker that fails to start rather than a guard that quietly holds fewer
        ranges than the file claims. Parsing here instead would put the deny set
        in two modules, which is the shape the table is trying not to have.
        """
        if self.blocked_destinations is None:
            return None
        return tuple(part.strip() for part in self.blocked_destinations.split(",") if part.strip())

    @model_validator(mode="after")
    def _a_configured_guard_names_at_least_one_range(self) -> "Settings":
        """There is no spelling of this variable that means "fetch anything".

        An empty value would be the one-token "off" the guard deliberately does
        not have (#95): a dev host that must reach its own ``/health`` names the
        ranges it still wants refused, so the weakening is a fact about the env
        file rather than about a boolean nobody greps for.
        """
        if self.blocked_destinations is not None and not self.blocked_destination_cidrs:
            raise ValueError(
                "REPLICATOR_BLOCKED_DESTINATIONS is set but names no range — unset it "
                "for the default deny set; there is no value that means 'fetch anything'"
            )
        return self

    @model_validator(mode="after")
    def _a_whole_fetch_fits_its_slowest_operation(self) -> "Settings":
        """The whole-fetch ceiling may not undercut a timeout a command is allowed (#104).

        Derived when the variable is unset, refused when it is set: an operator
        who never named this number cannot be holding a wrong opinion about it,
        and lifting it is what keeps #104's deploy off the boot path of a host
        that had only ever raised the per-operation ceiling (CR 1).
        """
        # Assigning inside an "after" validator is safe only while model_config
        # does not set validate_assignment, which would re-enter this validator
        # and recurse (CR 12).
        if "max_fetch_seconds" not in self.model_fields_set:
            self.max_fetch_seconds = max(self.max_fetch_seconds, self.max_fetch_timeout_seconds)
            return self
        if self.max_fetch_seconds < self.max_fetch_timeout_seconds:
            raise ValueError(
                f"REPLICATOR_MAX_FETCH_SECONDS ({self.max_fetch_seconds}) is under "
                f"REPLICATOR_MAX_FETCH_TIMEOUT_SECONDS ({self.max_fetch_timeout_seconds}) — "
                f"a command could ask for a per-operation timeout its whole fetch never reaches"
            )
        return self

    @field_validator("blob_prefix")
    @classmethod
    def _normalize_blob_prefix(cls, value: str) -> str:
        """Strip the slashes a key join would otherwise double or root wrongly."""
        return value.strip("/")

    @model_validator(mode="after")
    def _gcs_backend_needs_a_bucket(self) -> "Settings":
        """Refuse the pairing whose only symptom is in another repo.

        Checked here rather than in the store's constructor so it fails at
        settings construction — before the consumer group is joined and before a
        command can be read. A worker that boots on this misconfiguration fetches
        successfully, stores nowhere reachable, and publishes a ``blob_uri`` a
        consumer cannot tell from a reaped one.
        """
        if self.blob_backend == "gcs" and not self.blob_bucket:
            raise ValueError(
                "REPLICATOR_BLOB_BACKEND=gcs needs REPLICATOR_BLOB_BUCKET — "
                "there is no default bucket, and guessing one is how bytes land "
                "somewhere nobody reads"
            )
        return self

    @model_validator(mode="after")
    def _the_command_groups_stay_distinct(self) -> "Settings":
        """One group name per command stream — because the *override key* needs it.

        **Not for PEL safety, which was the reason this repo gave for years and it
        is wrong** (CR round 2). A consumer group is identified by *(stream key,
        group name)*, so the same name on ``content.fetch`` and
        ``content.replicate`` creates two unrelated groups that merely spell alike:
        their pending-entry lists are separate, and ``XAUTOCLAIM`` on one cannot
        see the other's. ``tests/worker/test_main_integration.py`` pins that
        against a live broker, since fakeredis is not the authority on what Redis
        scopes.

        The real constraint is local and narrow: ``consumer_name_for`` picks which
        name override applies by comparing against this group. With the two equal
        the question has no answer, and the wiring seam would have to invent one —
        so a config that makes it ambiguous is refused where it is written rather
        than resolved arbitrarily at boot.

        Legibility is the secondary reason and the older one: two same-named groups
        in ``XINFO`` on a broker three services share is a reading someone gets
        wrong under time pressure.
        """
        groups = {
            "REPLICATOR_CONSUMER_GROUP": self.consumer_group,
            "REPLICATOR_REPLICATE_CONSUMER_GROUP": self.replicate_consumer_group,
            "REPLICATOR_PERSIST_CONSUMER_GROUP": self.persist_consumer_group,
            "REPLICATOR_CAPTURE_CONSUMER_GROUP": self.capture_consumer_group,
            "REPLICATOR_MEDIA_CONSUMER_GROUP": self.media_consumer_group,
        }
        names = list(groups)
        for i, first in enumerate(names):
            for second in names[i + 1 :]:
                if groups[first] == groups[second]:
                    raise ValueError(
                        f"{first} and {second} "
                        f"must name different groups (both are {groups[first]!r}) — "
                        "the consumer-name override is chosen by group, so two groups "
                        "spelled alike leave no way to tell which override applies"
                    )
        return self

    @model_validator(mode="after")
    def _persist_has_somewhere_to_write(self) -> "Settings":
        """An enabled persist loop needs the permanent store (#114 step 6).

        Refused here rather than discovered per command: without a bucket every
        persist would close with a failure fact for what is a host misconfiguration,
        and Archiver would record each as a refusal of its bytes.
        """
        if self.persist_enabled and not self.permanent_bucket:
            raise ValueError(
                "REPLICATOR_PERSIST_ENABLED needs REPLICATOR_PERMANENT_BUCKET — "
                "persisting copies bytes into the permanent store, and none is configured"
            )
        return self

    @model_validator(mode="after")
    def _media_has_somewhere_to_keep_the_analysis_copy(self) -> "Settings":
        """An enabled media loop needs the permanent store (#362): the analysis copy is
        stored there, at ``uri_for(digest)``, which is the URI Processor's allowlist checks."""
        if self.media_enabled and not self.permanent_bucket:
            raise ValueError(
                "REPLICATOR_MEDIA_ENABLED needs REPLICATOR_PERMANENT_BUCKET — the analysis "
                "copy is kept in the permanent store, and none is configured"
            )
        return self

    @model_validator(mode="after")
    def _one_media_consumer_name_is_one_loop(self) -> "Settings":
        """An override names one consumer, so it can't name N loops (#370 Finding 6).

        Registered N times under one name, the loops would share one pending list, and
        the boot pass would hand each of them every abandoned command.
        """
        if self.media_consumer_name and self.media_concurrency > 1:
            raise ValueError(
                f"REPLICATOR_MEDIA_CONSUMER_NAME names one consumer; "
                f"REPLICATOR_MEDIA_CONCURRENCY={self.media_concurrency} runs that many. "
                "Unset the name (the loops take replicator-media-1..N) or run one loop"
            )
        return self

    @model_validator(mode="after")
    def _a_running_media_command_is_never_reclaimed(self) -> "Settings":
        """The media idle outlasts the deadline (#362 pre-flight, correction 2).

        No ``+xclaim`` means no heartbeat, so an entry being worked looks idle to the
        broker. Under the deadline, a second consumer would take it mid-fetch.
        """
        if self.media_claim_min_idle_ms <= self.media_max_seconds * 1000:
            raise ValueError(
                f"REPLICATOR_MEDIA_CLAIM_MIN_IDLE_MS ({self.media_claim_min_idle_ms}) must "
                f"exceed REPLICATOR_MEDIA_MAX_SECONDS ({self.media_max_seconds:g}) in ms — "
                "otherwise a running media command can be reclaimed by another consumer"
            )
        return self

    @model_validator(mode="after")
    def _captures_never_share_a_raw_store(self) -> "Settings":
        """Every capture byte lands in the captures bucket, and no raw byte does (#189).

        Refused at boot rather than per command, in three shapes. Capture on the
        object store with no capture bucket has nowhere to land; capture with
        persist on, on either backend, has no kept store but the raw one; and a
        capture bucket that *is* a raw bucket makes requirement 1 false by
        configuration, whatever the code does.
        """
        bucket = self.capture_bucket
        for name, raw in (
            ("REPLICATOR_BLOB_BUCKET", self.blob_bucket),
            ("REPLICATOR_PERMANENT_BUCKET", self.permanent_bucket),
        ):
            if bucket and bucket == raw:
                raise ValueError(
                    f"REPLICATOR_CAPTURE_BUCKET may not be {name} ({raw!r}) — "
                    "the captures bucket is the one Archiver may read, "
                    "so no raw blob may land there"
                )
        if not self.capture_enabled or bucket:
            return self
        if self.blob_backend == "gcs":
            raise ValueError(
                "REPLICATOR_CAPTURE_ENABLED with REPLICATOR_BLOB_BACKEND=gcs needs "
                "REPLICATOR_CAPTURE_BUCKET — captures may not land in the raw temp bucket"
            )
        if self.persist_enabled:
            raise ValueError(
                "REPLICATOR_CAPTURE_ENABLED with REPLICATOR_PERSIST_ENABLED needs "
                "REPLICATOR_CAPTURE_BUCKET — a capture may not be kept in the raw permanent store"
            )
        return self

    @model_validator(mode="after")
    def _a_whole_render_holds_its_waits(self) -> "Settings":
        """An enabled capture's deadline must fit all three waits (#138, CR 5).

        The navigation's first response, ``load`` and the condition are each bounded by
        the wait; launch and the screenshot share the 30 s left. Tighter, and a slow
        page's ``wait_timeout`` would arrive as the deadline's ``handler_error`` instead.
        Checked only when the browser is on, for capture or a browser fetch (#63), so a
        host that never renders keeps booting on the env file it had.
        """
        if not (self.capture_enabled or self.browser_fetch_enabled):
            return self
        needed = 3 * self.capture_max_wait_seconds + 30
        if needed > self.max_fetch_seconds:
            raise ValueError(
                f"REPLICATOR_CAPTURE_MAX_WAIT_SECONDS ({self.capture_max_wait_seconds}) "
                f"needs REPLICATOR_MAX_FETCH_SECONDS of at least {needed:g} "
                f"(three waits and 30 s), and it is {self.max_fetch_seconds:g}"
            )
        return self

    @property
    def worst_case_outage_seconds(self) -> float:
        """Upper bound on how long the worker absorbs a broker outage before exiting.

        The number ``deploy/replicator.service``'s ``StartLimitIntervalSec`` is
        sized against: the window must fit ``StartLimitBurst`` of these, or a
        permanently unreachable Redis produces exits too far apart to trip the
        limiter and the unit reads as ``active (running)`` forever. Logged at
        startup so the value is in the journal rather than only in two comments.

        It bounds **every** start, not only the one already consuming (#133):
        boot's broker calls retry with the same backoff and ceiling, so a start
        that boots into a down broker absorbs this too rather than exiting on
        its first ``ensure_group``.

        An upper bound, not the exact figure — the first few cycles back off
        less than the cap. Whether the unit survives an outage is pinned on the
        floor instead (#134): ``tests/test_deploy.py`` sums the waits themselves.
        """
        return self.max_consecutive_cycle_failures * self.error_backoff_max_seconds


@lru_cache
def get_settings() -> Settings:
    """Return the shared Settings instance."""
    return Settings()
