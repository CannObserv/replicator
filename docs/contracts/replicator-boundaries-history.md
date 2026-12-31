# Replicator boundaries history

**Status:** normative, and an annex to [`replicator-boundaries.md`](replicator-boundaries.md),
moved out of it to keep that file under its token budget. It binds as the charter does. It carries
the charter's one closed violation, kept as the worked example of tracking one to closure, and why
the policy stream had to land before the Phase 4 cutover (#451).

---

## Known violation — closed in deployment 2026-08-20, tracked here through its life

`blob_uri` **was** a host-local `file://` path with nothing on the wire saying so. Any consumer
had to live on Replicator's VM — a shared-filesystem data-plane coupling in a service otherwise
reached only through the broker, and a constraint on the *issuer's* deployment topology that
the issuer never agreed to. It was not theoretical: Watcher parsed the URI into a path and read
the bytes off this filesystem.

**#7 built the way out, and the deployment took it on 2026-08-20.** An object-store backend
satisfies the same `BlobStore` seam; Watcher ships `gs://` support with a capped re-issue
(CannObserv/watcher#275); and `/etc/replicator/.env` names the backend, so the live worker
announces `gs://co-gcs-blobs/...` — host-independent, readable by any identity holding
`objectViewer` on the bucket. The closure is verifiable where this section always said it would
be: the boot log's "storing blobs in an object store" line.

The section stays, past tense, rather than being deleted. It is the charter's one worked
example of a violation being *tracked honestly to closure* — recorded while it stood, pinned so
the remedy could not rot, and closed by an auditable operational fact rather than by a merge —
and the residual coupling below is still true and still worth a reader's attention.

**And the default did not change when it closed** (decided 2026-08-20, the day of the flip).
`REPLICATOR_BLOB_BACKEND` stays `local` in the code permanently: a default that moved with the
code would let one repo's merge make a cluster-wide decision, and `local` is the only backend
that works from a fresh clone with nothing provisioned, which is what every test run and CI job
needs. The section therefore closed on the **deployment** announcing `gs://` — a fact about
`/etc/replicator/.env`, verified in the worker's boot log — and not on anything a test in this
repo can assert.

That is worth stating plainly rather than leaving as a gap: the charter's own enforcement
convention is that its claims are pinned by tests, and this one cannot be. What the tests pin
instead is that the remedy exists and that the default is a deliberate choice; whether it is
*deployed* is an operational question, and the honest answer lives in the boot log.

**Pinned by a characterization test in both directions** — that the default backend still
announces `file://`, and that the object store announces a host-independent URI. The first
alone would let the remedy rot unnoticed; a charter that named a way out nobody could execute
would be decorative one step later than one that claimed the problem was solved.

**What closing it buys, stated precisely.** The data plane stops being host-local: a consumer
no longer has to share this VM. It does **not** become uncoupled — the filesystem mode is
replaced by an IAM grant on the consumer's service account, which is auditable and
host-independent but is still something an operator must hold up. That is a better coupling,
not the absence of one, and the charter should not be read as claiming otherwise.

Recorded here rather than omitted: a charter that asserts an isolation the code does not have
teaches its readers that the document is decorative.

## The policy stream and the Phase 4 cutover

**The stream was a precondition of the Phase 4 cutover, not a follow-on to it — and both halves
have now landed.** Watcher's limiter (`acquire_for_domain`, fed by 429s its own fetch path
observed) was load-bearing until that fetch path became a publish path, at which point it would
not have failed but silently become decorative, pacing publication rather than origin requests.
#12's default closed that window on the consumer side and #19 supplied the numbers; the
issuer-side half — Watcher publishing its `Domain` rows onto this stream — shipped with
[CannObserv/watcher#245](https://github.com/CannObserv/watcher/issues/245), closed 2026-08-06.
Watcher's limiter module is gone, replaced by its `content.fetch-policy` producer (itself stopped
at F1), and its four inert rate-limiter columns were dropped in watcher#272. A host with no
published policy still resolves to the fallback, which is the pre-#19 behaviour and is why the
consumer half could land first.
