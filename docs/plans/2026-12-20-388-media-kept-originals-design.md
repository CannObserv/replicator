# `content.media`: keep each kept original in the permanent store (#388)

**Status:** design, approved in outline by the operator on 2026-12-20 (archiver#693 decision 7:
option D, with `kept_uri`). Not built. The co-core fields below come first.

**Settled elsewhere, and not reopened here:**
- the choice of D over C and over full convergence: archiver#693;
- the sizing this doc builds on: [replicator-agent's D1–D5 answer](https://github.com/CannObserv/archiver/issues/693#issuecomment-7893759044).

## Problem

For a revision, the permanent store (`co-gcs-replicator`) holds the cohort's copy, and a
destination is publication only. For media, the issuer's destination (`co-gcs-publication`) is
today the **only** copy of `full`, `audio_track` and `audio_rendition`. Replicator keeps nothing
of them once the command closes. Today, a second filing, or a loss there, means downloading
again from a platform that may have removed the video or may be holding this host.

The cannabis.observer-wordpress#1128 backfill (~363 videos) is the point after which moving the
originals costs a copy per object instead of nothing.

## Decisions

1. **The issuer opts in, per command.** Keeping is retention policy, and charter test 2 puts
   policy with the issuer. So it is a co-core field on `ContentMediaCommand`, never a
   `REPLICATOR_*` setting:
   - `keep_originals: bool = False`;
   - `kept_storage_class: str | None = None`, one of `STANDARD`, `NEARLINE`, `COLDLINE`,
     `ARCHIVE`, or null for the bucket's default.

   Any other value, or a class sent without `keep_originals`, is refused
   `invalid_request_options` before any request.

2. **The fact reports the copy as `kept_uri`, on each kept output's result.** This is an
   additive `MediaOutputResult.kept_uri: str | None`. It is non-null exactly when the bytes are
   in the permanent store, and it equals `uri_for(content_fingerprint)`.
   - It is chosen over deriving the location from the digest, which is what persist's contract
     instructs. Media already reports `uri` and `public_url`, and R4 tells readers to use
     reported URIs.
   - Readers would still have needed a flag saying the copy exists. A derived URI must never
     name absent bytes.
   - **`kept_uri` is independent of `status`.** It can be set on a `failed` output whose
     destination copy failed, and so on a `media_failed` fact. The bytes are kept either way,
     and the issuer must hear so.

3. **Permanent first, then the destination by server-side copy.** For each kept output, with
   `keep_originals`:
   1. **Upload once** with the permanent bucket's `ChunkedWriter`, under the worker's own
      identity, to `blobs/<sha256>.bin`. That is `uri_for`'s one layout. The write is
      `media_type` as content type, stamped `co-content-sha256`, at `kept_storage_class`.
      - It is resumable and stop-aware, as today's destination upload is (#362 decision 5,
        #371).
      - Its session file is `<file>.kept.upload.json`, beside the destination's own.
   2. **Copy server-side** to `<stem>-<sha256>.<ext>` under the destination alias, with the
      destination's `object_options` and the same stamp.
      - The destination's own `ChunkedWriter` runs the copy, so it runs under the alias's
        credentials.
      - `co-gcs-publication-writer` already holds `objectViewer` on `co-gcs-replicator` (#114
        item 5), so no grant is added.
   - The VM's egress stays one upload per file, and scratch use is unchanged.
   - Without `keep_originals`, the path is today's, byte for byte.

4. **The copy is stop-aware: `ChunkedWriter.copy_if_absent`, Replicator-local.** co-core's
   `copy_if_absent` runs the whole rewrite-token loop in one `to_thread` call, so a cross-class
   multi-GB copy can outrun `TimeoutStopSec=180`. The new method:
   - runs one `Blob.rewrite` per thread call, under `if_generation_match=0`, each with
     `timeout=REPLICATOR_BLOB_TIMEOUT_SECONDS`;
   - checks `stop` between calls;
   - resolves a 412 by md5 against the digests already in hand, as the upload does. It reports
     identical bytes as already stored, and different bytes as `write_conflict`.

   **The client can't bound bytes per call.** The JSON API's `maxBytesRewrittenPerCall`
   isn't a parameter of google-cloud-storage's `Blob.rewrite`, nor of the query it builds
   [code: the installed client's `Blob.rewrite`, read 2026-12-20]. Each call ends when GCS
   returns a token [claim: GCS answers a long rewrite in slices], or at the timeout. The
   rehearsal measures how long a call actually takes. If one outlasts the stop budget, the
   bound goes on a raw JSON request through the client's authorized session. That leans on
   a private attribute, so it's decided then, with the measurement, not now.

   A stop abandons the copy. Nothing is visible until the rewrite completes, and the next
   delivery starts the copy again. The permanent upload is not repeated: create-if-absent finds
   the object and answers it stored. The rewrite token isn't persisted in this version. The
   rehearsal (below) decides whether it needs to be.

   It lives on `ChunkedWriter`, not in a third writer class. This is the same reason
   `ChunkedWriter` exists (#362 decision 5), and it deepens the duplication between the two
   create-if-absent implementations (review finding 2) by one method instead of one class.
   **Upstreaming it to co-core is a follow-up.** `content.replicate` needs the same thing before
   it files multi-GB objects (archiver#693 D4).

5. **Failures are classified by which store failed.**
   - **The permanent write is our own store, so any failure there is transient.** That is the
     analysis rendition's rule (`_store_failure`). The command retries after the reclaim idle,
     and no output is filed without its kept copy. Filing first and keeping later would invert
     the reason D exists.
   - **The destination copy classifies as today's destination upload does:**
     - 403: `provider_disabled`;
     - 400: `invalid_destination`;
     - md5 mismatch: `write_conflict`;
     - 5xx, 408 or a timeout: transient.

     Its `kept_uri` is set regardless.
   - **A missing source on the copy (404) is transient.** It means our own object vanished
     between the write and the copy, which takes an operator delete.

6. **Storage class is per object, set at write, and never changed by Replicator.**
   - Only a per-object class keeps `uri_for`, Processor's allowlist and replicate's source guard
     unchanged. A separate bucket would be a fourth store in three repos. A prefix breaks the
     layout. A lifecycle rule can't tell an original from an analysis rendition: same prefix,
     same `.bin`, and lifecycle has no content-type condition [claim: GCS lifecycle
     conditions].
   - The writer holds no `update`, so a later change is an admin rewrite.
   - **The cost is stated in the contract.** Copying the destination object out of a colder
     permanent copy is a cross-class rewrite that pays retrieval on the read [claim: GCS
     pricing; check at build]. It happens once per output.
   - The analysis rendition stays on the bucket's default, since Processor reads it.

7. **Order and compatibility need no flag day.**
   - A Replicator without the co-core field decodes `keep_originals` away, because the consume
     path uses the canonical `extra="ignore"` model. Its fact then carries no `kept_uri`, which
     tells the issuer plainly that nothing was kept.
   - `worker ready` adds `media_keep_originals: supported` for the operator.
   - Archiver may set the field whenever it has the co-core release. It reads `kept_uri`, not a
     capability.

## Contract change

The media contract (`docs/contracts/content-media-issuer-contract.md`):
- the two command fields and `kept_uri` in **What the command means** and **The fact**;
- the order and the failure split (decisions 3 and 5) in **What Replicator does**;
- the storage-class cost and the copy's stop behaviour in **Limits**;
- **Charter check:**
  - Test 1: content-addressed bytes, kept on the issuer's request, as persist keeps them.
  - Test 2: the policy is the issuer's field.
  - Test 3: nothing new is echoed.
- the stale "built, not deployed" status line, fixed in the same pass.

Elsewhere:
- **STORAGE.md:** the permanent store gains a GB-scale population with no lifecycle and a 7-day
  soft delete.
- **INFRASTRUCTURE.md:** `co-gcs-replicator`'s row.
- **ARCHITECTURE.md:** the `media_store.py` line.

**co-core** (CannObserv/cannobserv, a cross-repo issue opened from this doc):
- `ContentMediaCommand.keep_originals` and `.kept_storage_class`;
- `MediaOutputResult.kept_uri`;
- the strict `*Emit` twins and docstrings.

All of it is additive. Replicator's pin rises to that release's patch floor.

## Proving it

- **TDD, on the existing fakes:**
  - a kept output lands at `uri_for(sha256)` and at the destination;
  - without the opt-in nothing changes;
  - a redelivery writes nothing new;
  - a stop between rewrite calls leaves the entry pending, with no destination object;
  - a 412 with equal md5 is stored, and with another md5 is `write_conflict`;
  - a permanent-store failure is transient and files nothing;
  - `kept_uri` rides a `media_failed` fact.
- **The rehearsal, operator-run on the test buckets:**
  - an object at the current `REPLICATOR_MEDIA_MAX_BYTES`, 12 GiB since #393, copied
    `co-gcs-test-replicator` → `co-gcs-test-publication`, same class and `COLDLINE` →
    `STANDARD`. Rehearse at the ceiling, not a fixed size: a raise moves the bound this
    proves;
  - recorded: rewrite calls, bytes per call, the longest single call, elapsed time, and the
    time from a stop to the return of the call in flight;
  - if the longest call exceeds about 120 s (inside `TimeoutStopSec=180`, with the other
    loops' drains), the raw request with `maxBytesRewrittenPerCall` in decision 4 is built;
  - if a cross-class copy takes minutes, persisting the token (as #371 persists the upload
    session) becomes a follow-up.
- **In production,** after the deploy: one TVW command with `keep_originals`. Its `kept_uri`
  objects get a read-only `get_blob` (size, md5, class, stamp).

## Accepted limitations

- **Outputs filed before the deploy have no kept copy.** That is the three production commands
  so far, plus anything issued until Archiver sets the field. Each can be backfilled by a
  server-side copy, publication → permanent, with no re-download: every kept output is
  create-only, stamped and `allUsers`-readable. That is a separate, operator-run script, and
  whether and when to run it is a follow-up on archiver#693.
- **The two create-if-absent implementations stay** (review finding 2). This doc adds a method
  to `ChunkedWriter` rather than unifying them. Unifying belongs with the co-core upstreaming
  in decision 4.
- **At-rest cost doubles** for each kept original: the permanent copy, then the destination.
  That is the price of D, and the operator chose it.
- **A non-GCS destination is out of scope.** `KNOWN_PROVIDERS` is `("gcs",)`.
