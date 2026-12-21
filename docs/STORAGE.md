# Replicator Temp Storage

The blob tree: how a fingerprint becomes a path, what the three populations under
`REPLICATOR_BLOB_DIR` are, and why the sweep reaps some of them and never others.
Replicator is the producer in archiver's temp-cache protocol, so the cleanup
obligation is Replicator's.

## Two backends, one seam

`REPLICATOR_BLOB_BACKEND` selects which store the worker builds (#7). Everything
downstream takes a `BlobStore` and cannot tell which one it got — that is the
property the seam exists for, and the reason the consume path is untouched by
the second backend.

**The store is the cluster's shared one since #114.** `LocalBlobStore` and
`GcsBlobStore` come from `co_core_sync.drivers.blobstore`, behind
`co_core.pure.util.blobstore.BlobStore` (cannobserv#475; the contract is
cannobserv's `docs/BLOBSTORE.md`), and Observo's permanent archive runs the same
classes over its own bucket. What stays in this repo is temp-tier policy: the
sweep, the ceiling, the TTL — and one construction-time choice the worker makes
for both backends, `touch_on_rereference=True`, which is **not** the shared
store's default (see **Retention**). `tests/storage/test_shared_store.py` pins the
properties the consume and replicate paths rely on; `tests/worker/test_main.py`
pins the knob.

| | `local` (default) | `gcs` |
|---|---|---|
| `blob_uri` | `file://<blob_dir>/<ab>/<cd>/<sha256>.bin` | `gs://<bucket>/<prefix>/<sha256>.bin` |
| Who can read it | processes on this host, through the filesystem | any identity granted `objectViewer` on the bucket |
| Layout | sharded two levels | **flat** — a bucket namespace has no directories to degrade |
| Write safety | temp file + `os.replace` + `fsync` | `if_generation_match=0` — a create, never a put |
| Retention | the in-worker sweep, on `mtime` | the bucket **lifecycle rule**, on `customTime` |
| Size ceiling | `REPLICATOR_BLOB_MAX_TOTAL_BYTES` | **not enforced** — see below |
| Reachability check | `warn_if_unreachable` walks the ancestors | `preflight_object_store` fails the boot on a one-object listing |
| Per-operation timeout | n/a (local I/O) | `REPLICATOR_BLOB_TIMEOUT_SECONDS`, and it is in the unit's shutdown budget |

**`local` is the default and stays the default** (decided 2026-08-20). Not a
holding position until the cluster catches up — a permanent one, for two reasons
that outlast the migration:

- **A default that moved with the code would deploy a cluster decision.** A
  worker announcing `gs://` before its consumers can read it puts every watched
  item into re-fetch-until-capped against live origins
  (CannObserv/watcher#275). One repo's merge must not be able to cause that.
  (The ordering held in practice: Watcher shipped and the VM flipped on
  2026-08-20, in that order, on the same day.)
- **`local` is the only backend that works with nothing provisioned.** The object
  store needs a bucket, a lifecycle rule and two IAM grants that no checkout
  carries. Every test run, dev worker and CI job wants the backend that needs no
  cloud account — and that population is permanently larger than the production
  deployments.

So the production posture is a deployment's configuration, not a repo's, and the
boundaries charter's *Known violation* closed on exactly that: the deployment
announcing `gs://` (2026-08-20), with the default unchanged.

**What the object store removes, and what it does not.** It removes the
host-local data plane: a consumer no longer has to live on this VM, and the
ancestor-permission trap below stops existing. It does **not** remove the
coupling — it changes its kind, from a filesystem mode this process can inspect
to an IAM grant it cannot. `preflight_object_store` proves the bucket is there
and readable *by the worker*; whether the consumer may read is verified where
the grant is made ([INFRASTRUCTURE.md](INFRASTRUCTURE.md)), not at boot.

**A missing blob is a `FileNotFoundError` on both backends.** The object store
translates the SDK's `NotFound`, so the consume path keeps one catch for "these
bytes are gone" rather than one per backend, and `src/worker/replicate.py` stays
free of `google.api_core`. Every *other* provider failure propagates with its
status intact and is classified by the caller through
`src.core.errors.is_terminal_provider_status` — the same status rule the replicate
*write* path has used since CR #27. Only the transient half is claimed: 5xx,
408/429 and anything with no status become a transient error that parks the
command; a terminal 4xx (a misprovisioned grant) stays unclassified and takes the
existing ceiling-then-DLQ path, which is what gives an operator a reclaim window
to fix the grant before anything is closed against an issuer.

**The preflight is a one-object listing, not an existence check.** `Blob.exists()`
catches `NotFound` and returns `False` — for a missing *bucket* exactly as for a
missing object — so an existence-based probe cannot see the likeliest
misconfiguration there is, a typo in `REPLICATOR_BLOB_BUCKET`. Listing raises, and
needs only `storage.objects.list`, which both grants already carry.

**Every `BlobStore` call from a coroutine goes through `asyncio.to_thread`.** The
seam is synchronous — an async twin would be a wide refactor for no behavioural
gain, and `AsyncGcsDriver` is itself `to_thread` around a blocking SDK — so the
rule lives at the call sites and is held by `tests/worker/test_storage_offloop.py`,
which watches which thread the store actually ran on. It was already needed
before the object store: the local backend's temp-then-rename write ends in an `fsync`.

The cost of that is a **fourth term in the unit's shutdown budget**: `to_thread`
puts a store beyond cancellation, so SIGTERM waits out an upload in flight
exactly as it waits out a sweep. `tests/test_deploy.py` sums the poll window, the
pacing sleep, the fetch ceiling and `REPLICATOR_BLOB_TIMEOUT_SECONDS` against
`TimeoutStopSec`. The sweep and the storage term are mutually exclusive in
practice — one per backend — so the sum deliberately overcounts.

## Variables

Every one is read from `/etc/replicator/.env` like the rest of the worker's
configuration — [ENVIRONMENT.md](ENVIRONMENT.md) keeps the boundary between that
file and the repo `.env`, and indexes these by name. They live here because each
default is an argument about the behaviour the rest of this document describes.

- `REPLICATOR_BLOB_BACKEND` — which store holds the fetched bytes, and therefore what scheme `blob_available.blob_uri` carries; `local` (default) or `gcs` (#7). **`local` is the permanent compiled-in default** (decided 2026-08-20), so enabling the object store is always an explicit act in this file. Two reasons: a default that moved with the code would let one repo's merge make a cluster-wide decision — a worker announcing `gs://` before its consumers can read it puts every watched item into re-fetch-until-capped against live origins (CannObserv/watcher#275) — and `local` is the only backend that works with nothing provisioned, which is what every test run, dev worker and CI job needs. The ordering was load-bearing and held: Watcher shipped `gs://` support and this VM flipped to `gcs`, in that order, on 2026-08-20. A typo fails at startup rather than falling back to a working backend, because "blobs written where nobody looks" has no local symptom
- `REPLICATOR_BLOB_BUCKET` — the bucket the `gcs` backend writes temp blobs into; **no default**, and empty is legal only while the backend is `local`. The pairing `gcs` + empty is refused at settings construction — deferring it would announce `gs:///<key>`, which no consumer can open and none can tell apart from a reaped blob. Deliberately **not** the replication bucket: these are arbitrary bytes from arbitrary origins held for days, and the permanent-artifact bucket's grant withholds `delete` precisely so nothing can erase it, which is the opposite of what a temp store needs
- `REPLICATOR_BLOB_PREFIX` — key prefix inside that bucket; default `blobs`. Normalized to carry no leading or trailing slash, because it is joined into an object key and the same derivation is what `uri_for` compares an incoming `blob_uri` against (T3a) — a prefix that round-trips differently through the two would refuse a blob this store really did mint
- `REPLICATOR_PERMANENT_BUCKET` — the permanent content-addressed store (#114); **no default**, and empty reads none. Not a temp store and never written by the fetch path: it is a second **source** for `content.replicate`, whose `blob_uri` may name `gs://<bucket>/blobs/<sha256>.bin`, so a publication can follow a persist long after the temp blob expired. **Fetched blobs reach it only through the `content.persist` loop** (#114 step 6, off unless `REPLICATOR_PERSIST_ENABLED`): create-if-absent under the digest, and the store re-hashes the bytes before the write (cannobserv#492), so a corrupt temp blob is refused `source_corrupt` rather than kept. `content.media` writes there too, under the same layout: `analysis-audio/1` (#362) and, on the issuer's opt-in, the kept originals (#388, [below](#medias-bytes-362)). Nothing here updates or deletes an object in it, and the worker's identity holds neither permission: `objectCreator` + `objectViewer` only ([content-persist-issuer-contract.md](contracts/content-persist-issuer-contract.md)). Read under either backend, because persisted bytes live in GCS whichever backend holds the temp tier. Built with touch **off** — the permanent writer holds no `update`, and a permanent object has no clock to move — and preflighted at boot like the temp bucket: a bucket that does not answer stops the boot, naming it (`permanent blob bucket is not usable`); a good one logs `reading persisted blobs from a permanent store`. The prefix is the store's default, `blobs`, not a setting: readers derive the location with co-core's `gcs_uri(bucket, digest)`, whose default it also is. `co-gcs-replicator` on this VM from the #114 step 5 deploy ([INFRASTRUCTURE.md](INFRASTRUCTURE.md))
- `REPLICATOR_CAPTURE_BUCKET` — the captures bucket (#189, archiver#380 D4); **no default**. Every capture byte lands there and no raw one does: Archiver is granted to read this bucket alone, and its `content.blobs` boundary has no exceptions. **Two tiers in one bucket, by constant prefix**, not by setting: temp `temp/<sha256>.bin`, touch on (the lifecycle rule's `matchesPrefix` and the IAM condition carry `temp/`); kept `blobs/<sha256>.bin`, touch off (co-core's default prefix, so a reader derives it with `gcs_uri(bucket, digest)`, as Archiver does). Persist routes by **family**: a `blob_uri` the captures stores minted is kept here, anything else in `REPLICATOR_PERMANENT_BUCKET`, and neither reaches the other. Replicate refuses a capture's URI `invalid_source` by name. Required for capture under `gcs`, and for capture with persist on either backend; may not equal either raw bucket — all refused at settings construction. Read under either backend, like the permanent bucket. Preflighted at boot (`capture bucket is not usable` stops it); a good one logs `storing captures in their own bucket` with both prefixes. `co-gcs-captures` on this VM ([INFRASTRUCTURE.md](INFRASTRUCTURE.md#the-captures-bucket-189))
- `REPLICATOR_BLOB_TIMEOUT_SECONDS` — how long one object-store operation may block before it gives up; default `30`, `gcs` only, must be positive. **It is in the unit's shutdown budget**, not just the handler's: storage runs inside `asyncio.to_thread`, which puts it beyond cancellation, so SIGTERM waits out an upload in flight exactly as it waits out a sweep. `tests/test_deploy.py` sums it with the poll window, the pacing sleep and the fetch ceiling against `TimeoutStopSec` — raise this and the unit's window may need raising with it. Deliberately far below the fetch ceiling: this is the storage half of a command whose network half has already happened, and nothing else is waiting on the origin
- `REPLICATOR_BLOB_DIR` — temp-storage root for fetched bytes on the `local` backend; default `/var/lib/replicator/blobs`, the unit's `StateDirectory=` (absolute since #151: a relative one would resolve inside the read-only release). Resolved to an absolute path at store construction — `file://` URIs require it. **Unused under `gcs`**, where no directory is created at all: an empty tree at the configured path would read as a broken store rather than an unused one
- `REPLICATOR_BLOB_TTL_SECONDS` — how long a blob survives after it was **last referenced**; default `604800` (7 days). **Now a stated contract commitment**, not a local knob: `docs/contracts/content-fetch-issuer-contract.md` promises consumers at least seven days from last fetch reference, and lowering this is a breaking change announced there before it happens, accepted range `0 < n ≤ 315360000` (10 years). Measured from mtime, which the store refreshes on its short-circuit, and published on each fact as `blob_expires_at`. Under `gcs` this variable still sets the *published* horizon, but the reap is the bucket's lifecycle rule — so the two are configured in different places and **must be kept in step by hand**; a rule shorter than this value announces a window the bucket will not honour. See [**Retention**](#retention) below for why the object-store horizon is a floor rather than an exact time. The number is a published commitment to archiver (archiver#118), not a local tuning knob — raise it if a `content.blobs` consumer says it needs longer. **Out of range fails at startup**, not at the first fetch: the horizon is arithmetic, and an absurd value would raise mid-handler *after* the bytes were stored, orphaning them (#28)
- `REPLICATOR_BLOB_SWEEP_INTERVAL_SECONDS` — how often the tree is walked; default `900`. Also the staleness bound on the measured byte total the ceiling reads. **`local` only** — under `gcs` the sweep does not run and the window is a bucket lifecycle rule instead
- `REPLICATOR_BLOB_TEMP_GRACE_SECONDS` — how long a `.tmp` may live before the sweep treats it as debris, and how long an empty shard is left before the sweep removes it (#159); default `3600`. Deliberately unrelated to the TTL and far shorter — see [**Retention**](#retention)
  below
- `REPLICATOR_BLOB_MAX_TOTAL_BYTES` — ceiling on everything the blob tree holds; default `2147483648` (2 GiB). Crossing it pauses fetching (`TransientFetchError`); it never shortens the TTL. **Not enforced under `gcs`** — it bounds a shared disk, and a bucket is not one; re-deriving a bucket's size would mean listing every object every cycle to compute a number the lifecycle rule already acts on. Nothing replaces it: the per-blob `REPLICATOR_MAX_BLOB_BYTES` cap still holds and cost is watched by a billing budget alert, neither of which is this ceiling. The worker says so at boot, naming this variable, because the operator reading it here is the one who would otherwise assume it applies
- `REPLICATOR_MAX_BLOB_BYTES` — ceiling on one fetched body; default `67108864` (64 MiB). A storage guard and, since #104, a memory one: co-core's fetch driver buffers the whole response before returning it, so the worker's fetch client counts each body on the wire and **stops reading at the ceiling** (`BodyCeilingTransport` in `src/worker/egress.py`) — a 2xx is refused at the first byte over, or before any byte when its `Content-Length` already says so; any other status is cut short there instead, since its body is never kept and its status is the outcome. The handler still measures the *decoded* body before storing it, which is the only check a compressed one gets. Over the ceiling ⇒ `PermanentFetchError` (`too_large`) ⇒ DLQ

## Media's bytes (#362)

**Nothing media fetches is a temp blob.** A command's files sit in
`REPLICATOR_MEDIA_SCRATCH_DIR/<command_id>/` (0700) while it runs. The directory is deleted
when the command's fact is published or it fails transiently with no stop. A stop or a crash
keeps it for a resume (#371): partials as `<name>.part`, finished files beside a record of their
sha256, and an upload's session URI (0600), the permanent store's as `<name>.kept.upload.json`. Boot reaps a directory whose last delivery began more
than `REPLICATOR_MEDIA_MAX_SECONDS` plus `REPLICATOR_MEDIA_CLAIM_MIN_IDLE_MS` ago. Kept outputs go to the issuer's
destination (`<stem>-<sha256>.<ext>`, create-if-absent), and `analysis-audio/1` goes to the
permanent store at `blobs/<sha256>.bin`, the `uri_for(digest)` `content.process` checks. There
is no temp tier and no `content.persist` for either.

**With `keep_originals`, kept outputs land there too** (#388), at the command's class, then copy
server-side to the destination: GB-scale objects up to `REPLICATOR_MEDIA_MAX_BYTES`, kept for
good (no lifecycle, 7-day soft delete, no `delete` or `update` grant). Media is outside `REPLICATOR_BLOB_MAX_TOTAL_BYTES`,
bounded instead by `REPLICATOR_MEDIA_MAX_BYTES` per file and `REPLICATOR_MEDIA_DISK_RESERVE_BYTES`
of free space ([ENVIRONMENT.md](ENVIRONMENT.md)).

## The blob tree

- **A blob is `file://<blob_dir>/<ab>/<cd>/<sha256>.bin`.** Sharded two levels to bound directory fan-out; the extension is a constant `.bin`, **never** derived from `media_type` — identical octets can arrive under different Content-Types, and two paths for one fingerprint would defeat `exists()` as a short-circuit. Writes go through a temp file + `os.replace`: presence at a content-addressed path is what readers take as proof the bytes are complete. Design: `docs/plans/2026-07-31-replicator-mvp-open-questions-design.md`.
- **Blob modes are set on creation only.** Files land at `0644`, directories the worker creates at `0755` — both by explicit `chmod`, since `mkstemp` creates at `0600` and `mkdir`'s mode is masked by the umask. A directory that **already exists is never re-chmod'd**: it belongs to whoever provisioned it, and `chmod` on an unowned-but-writable mount raises `EPERM`. The cost is a silent trap — a `0700` level anywhere in the chain stores and publishes normally while no other service can open the `blob_uri` — so `warn_if_unreachable` walks `blob_dir` **and every parent** at startup and names each blocking level. Traversal needs `+x` all the way up, and the likeliest mistake is a restrictive parent over a fine leaf. `co_core_sync.drivers.blobstore.local.ensure_directory`, `src/worker/main.py::warn_if_unreachable`.

- **Captures have their own root under `local`: `<blob_dir>/captures/<ab>/<cd>/<sha256>.bin`** (#189). Not shared, because persist routes by URI and a shared root makes a capture's `file://` URI and a fetched blob's the same string; a capture would then be kept in the raw permanent store. Made only while capture is on. `captures` is eight characters, so the raw tree's `??/??` globs never reach into it — the sweep takes both roots, one pass, summed into the one `BlobUsage`: one disk, one ceiling. **A capture and a fetched blob with identical bytes are two objects** on either backend, each on its own clock; before #189 they were one.

## Retention

`docs/plans/2026-07-31-replicator-mvp-open-questions-design.md` §4 scope-cut retention; #5 settles it. Replicator is the producer in archiver's temp-cache protocol, where **the producer cleans up**.

- **The TTL runs from last reference, not first store.** `store` short-circuits on an existing content-addressed path but its caller publishes a fresh `blob_available` either way, so a re-fetch of unchanged bytes would otherwise announce a blob already partway through its TTL. `LocalBlobStore` therefore `os.utime`s on the short-circuit branch, swallowing `ENOENT` — the sweep can unlink between the existence check and the touch, and the fallout of that race is a `blob_uri` that fails to open, not a dead-lettered command. That touch is `touch_on_rereference=True`, which the worker passes; the shared store defaults it **off** (#114).
- **The horizon that clock implies is published, and it errs early.** `blob_available.blob_expires_at` carries `stored_at + REPLICATOR_BLOB_TTL_SECONDS` (cannobserv#301, #28), so a consumer records a cache expiry instead of re-deriving one from a retention policy it does not own and a clock start it cannot see. `stored_at` is read *before* `store`, so it lands at or before the mtime the sweep measures against; the sweep then runs only every `REPLICATOR_BLOB_SWEEP_INTERVAL_SECONDS`. Both terms push the real reap later than the announced horizon, which is the only safe direction — a consumer acting on it re-fetches early rather than opening a dead `blob_uri`.
- **The blob tree holds three populations, and they are not interchangeable.** Finished blobs (`<ab>/<cd>/<sha256>.bin`) reap on the TTL; in-flight temporaries (`.<sha256>.<random>.tmp`) are **not garbage** — reaping one makes the writer's `os.replace` fail with `ENOENT` and dead-letters a good command — so the sweep matches `*.bin`, never `iterdir()`, and ages temps out on their own much longer grace. Empty shard directories go **last**, by `rmdir` only, whose refusal to touch a non-empty directory is the safety property. And only once **older than `REPLICATOR_BLOB_TEMP_GRACE_SECONDS`** (#159): a store makes its `<ab>/<cd>` *before* its temporary, so a fresh shard is empty and still a writer's, and an `rmdir` there failed the `mkstemp` (a transient, one reclaim late). The grace cannot cover an *old* empty shard the store has just found, so the worker's store (`src/storage/local_store.py`) tries the write once more on `FileNotFoundError`; the retry makes every level afresh, inside the grace. The cost: each level outlives the sweep that emptied it by a grace — reaping a blob touches its `<cd>`, removing `<cd>` touches its `<ab>` — so an emptied `<ab>` can take two graces and two sweeps to go. Entries only; `bytes_remaining` never counted directories.
- **The ceiling is backpressure, not a faster clock.** Over `REPLICATOR_BLOB_MAX_TOTAL_BYTES` the byte path raises `TransientFetchError` *before* fetching, so the command stays in the PEL and returns via `claim_stale` once a sweep frees space. What it measures is everything the tree holds — surviving blobs **and** the temporaries the sweep is waiting out, since a crash loop fills the disk with debris the ceiling would otherwise not see. The per-population counts stay split in the sweep log so a rising temp count cannot hide inside a healthy blob one. Reaping a blob still inside its TTL to make room would convert a local disk problem into a `blob_uri` another repo cannot open — the one failure mode with no local symptom.
- **One `BlobUsage`, two writers.** The sweep's `observe` is the measured total; the byte path's `add` is the estimate between sweeps, because a burst can cross the ceiling long before the tree is walked again. Wiring the two halves to separate instances leaves both individually correct and the guard permanently unreachable — `tests/worker/test_main.py` pins the identity.
- **Orphans are recorded where they are exact.** A publish that fails after the store leaves bytes with no fact and no `command_id`, invisible to any query starting from `content.blobs`. `src/worker/handler.py::_publish` logs the fingerprint at that moment and re-raises untouched; the sweep then treats orphans as ordinary aged blobs. Reconciling the tree against `content.blobs` instead would make a *delete* decision depend on another service's stream-trimming policy.
- **Under `gcs`, none of the four bullets above apply, and the reasons are worth stating.** The sweep does not run at all — walking a bucket means listing every object every cycle, O(n) Class A operations forever, to re-derive a number the lifecycle rule already acts on, and it would be reaping on a clock this worker no longer owns. The three populations collapse to one: there are no temporaries (a failed conditional create leaves no object, rather than a truncated one at a name that asserts a sha256) and no shard directories to empty. And **`REPLICATOR_BLOB_MAX_TOTAL_BYTES` is not enforced** — it bounds a shared disk and a bucket is not one. Not enforced means the byte path is handed **no ceiling at all** (`ceiling_bytes=None`), not a ceiling it happens not to reach: `BlobUsage` has two writers and only the sweep's `observe` can bring the number *down*, so a ceiling passed to a backend with no sweep would meet the byte path's own ever-rising estimate and park every command there — transiently, forever, waiting on a sweep that does not exist. A worker that has silently stopped fetching while every health signal looks fine. That is a safety property given up rather than replaced: what still holds is the per-blob `REPLICATOR_MAX_BLOB_BYTES` cap, and what covers the rest is a billing budget alert, which no process here can enforce. The worker says so at boot, naming the variable, because the operator who needs that line is the one reading it in `/etc/replicator/.env` and assuming it applies.
- **The lifecycle rule reads `customTime`, not creation age, and the difference is the whole TTL semantics.** "Since last referenced" is expressible on a bucket only because `GcsBlobStore` stamps `customTime` on the create and again on the re-reference path — the exact port of `os.utime` on the short-circuit branch. **That is the `touch_on_rereference=True` the worker passes, and it is not the shared store's default** (#114): the same class serves an append-only tier whose writer holds no `update`, so off is the safe omission there — and off here it would stamp no `customTime` at all, the rule would never match, every store would still succeed, and the bucket would empty only through its `age: 365` backstop. A `daysSinceCustomTime` condition then means what the local `mtime` sweep meant. A plain `age` condition would reap a blob re-referenced moments ago, and it would do it invisibly, because re-fetching unchanged bytes never rewrites the object. **The cost is precision**: lifecycle granularity is one day and enforcement is asynchronous, lagging the condition by up to 24 h and sometimes more. So `blob_expires_at` stops being an exact horizon and becomes a **floor** — the blob is guaranteed no *shorter* than announced, and may outlive it. That is the same safe direction the local backend already errs in, one order of magnitude wider.
- **The sweep runs in the worker, not a systemd timer.** A timer survives a crashed worker, but a worker that is not running is not writing blobs either. It rides the same stop event as the consume loop (`src/worker/loop.py::park`) and walks the tree via `asyncio.to_thread`, so retention never becomes a source of consume-path latency. A failed sweep is absorbed and retried next cycle — retention is not load-bearing for correctness, and the ceiling is the guard for a tree that cannot be reaped.
