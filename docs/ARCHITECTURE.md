# Replicator Architecture

Founding design: `docs/plans/2026-06-25-replicator-mvp-design.md`. Parent strategy lives in archiver (`docs/plans/2026-06-25-observer-cluster-integration-strategy-design.md`); Replicator is its Phase 3.

Module layout: what each file under `src/` owns, and where everything else in
the tree sits. `AGENTS.md` keeps the rules needed on nearly every task; what each
bus stream carries is in [STREAMS.md](STREAMS.md), the rules common to all of
them in [CONVENTIONS.md](CONVENTIONS.md), and blob-tree and retention rules in
[STORAGE.md](STORAGE.md).

## What it owns, and what it emits

Owns content fetching, temp storage, and fingerprinting — the network-bound, byte-handling work re-homed out of Watcher. Driven by **commands** on the Redis change bus; reports outcomes as **facts**.

```
content.fetch (command) → fetch → fingerprint → temp-store → blob_available (fact)
                        ↘ closed without bytes ───────────────→ fetch_failed  (fact)
content.replicate (cmd) → guards → create-if-absent ────────→ replication_complete (fact)
                                 ↘ refused / conflict ──────→ replication_failed  (fact)
```

## Project Layout

`src/worker/` is the primary process — the bus consumer, with the byte path, the
failure fact, the retention sweep, the pacer, and the `content.fetch-policy` reader
each behind their own seam. The content-addressed temp store is **co-core's** since #114 —
`co_core_sync.drivers.blobstore` behind the `co_core.pure.util.blobstore.BlobStore`
protocol (cannobserv#475), **two backends** (`local`, `gcs`) selected by
`REPLICATOR_BLOB_BACKEND`, default `local` (#7) — and `src/storage/` keeps only
temp-tier policy: the retention sweep, and the one-retry write that keeps the
shared local store safe under it (#159). `src/api/` is the dev-only `/health`
app; `src/core/` holds config, logging, and the consume path's failure vocabulary;
`tests/` mirrors `src/`.

```
src/worker/     — Bus consumer; the primary process
src/worker/main.py   — Entry point and composition root: boot order, backend selection, signals, supervision; one `AsyncExitStack` closes all it opened, in reverse (#399)
src/worker/wiring.py — What a kind's wiring hands run(): `Shared` (one of each per worker), `LoopSpec` (its loops and `worker ready` fields), `close_logged` (#399)
src/worker/consumers.py — Each group's consumer and the name it registers under (#77, #370)
src/worker/loop.py   — The consume path: poll → dispatch → ack, DLQ, dedupe, recovery; one loop per command stream, parameterized by CommandSpec
src/worker/handler.py — The byte path behind the Handler seam: fetch → fingerprint → store → publish
src/worker/headers.py — The request-header rules: names, values, the refused set, the count and byte bounds; shared by the handler's `headers` guards and the fetch credential table (#11, #216)
src/worker/egress.py — The destination guard: a transport refusing loopback, private, tailnet and IANA special-purpose addresses per redirect hop (#95, #161); an answer it cannot check retries, never passes (#100). Beside it, the body ceiling: every hop's body counted on the wire and not read past `REPLICATOR_MAX_BLOB_BYTES` (#104). Outside both, the command scope (#216): every hop reads its command's scope from a `ContextVar` the handler sets, carries that command's cookies only, and carries a fetch credential only when `https`, port 443 and the host are in every binding's scope — otherwise `credential_refused`, never sent bare
src/worker/tls.py — The fetch client's trust store (#298): one process-wide context, certifi's roots plus the vendored Mozilla intermediates (`src/worker/certs/`, written by `scripts/refresh_intermediates.py`, self-signed rows dropped: they'd be anchors); and ChainCompleter, which on verify codes 20/2 fetches the leaf's AIA `CA Issuers` URL through the guard and adds the issuer to that context, so the handler retries once
src/worker/browser.py — The renderer behind the Renderer seam: one pinned headless Chromium per render, sandboxed, scrubbed env, one at a time; a screenshot (render) or the serialized document (load, #63); says what happened to the page, never the wire reason (#138)
src/worker/browser_fetch.py — BrowserFetcher, the Fetcher behind render="browser": load (after the command's wait, #285) → a FetchResult describing the stored document, render errors in fetch's vocabulary (#63)
src/worker/browser_egress.py — The browser's egress guard: a per-render SOCKS5 listener vetting every connection a page opens with egress.py's DestinationGuard, dialling the address it checked (#138)
src/worker/browser_cgroup.py — The delegated browser/ cgroup (cap, swap 0, group-kill, pids) and the worker leaf's memory.low re-claim (#138)
src/worker/reporter.py — The failure fact behind the FailureReporter seam: fetch_failed on content.blobs
src/worker/retention.py — The sweep task: cadence, usage accounting, ceiling reporting
src/worker/pacing.py — Per-host request spacing; the mechanism half of politeness (#12, escalating on 429 since #25), with Invintus's fixed floor (#390) and a stated `Retry-After` (#446)
src/worker/holds.py — HoldBook: the hosts that refused us, one file each; media sets, every fetching path reads; time or an operator ends one (#362, #390, #446)
src/worker/policy.py — The content.fetch-policy consumer: the map, and the groupless tail (#19)
src/storage/    — Temp-tier policy only. The store itself is co-core's: `co_core_sync.drivers.blobstore` (cannobserv#475, #114)
src/storage/sweeper.py — Retention: TTL reap, stale temps, empty shards; the measured size
src/storage/local_store.py — The shared local store, retrying a write once when a sweep took its shard (#159)
src/api/        — FastAPI app (/health only; not part of the MVP loop)
src/api/main.py — App factory, lifespan, router registration
src/core/       — Shared domain logic, logging, config
src/core/errors.py   — TransientError / PermanentError (what the loop catches) + the *Fetch/*Replicate leaves + FailureReason / ReplicateReason / PersistReason / CaptureReason / MediaReason
src/worker/replicate.py — The content.replicate handler: alias resolve, T3/T3a guards, refusals; upload or server-side copy
src/worker/aliases.py — The provisioned destination set, read once from env-referenced host config
src/worker/credentials.py — The fetch credential table: `fetch-<role>` → header, hosts and a `SecretStr` value read from a host file, once at boot (#216)
src/worker/replicate_reporter.py — replication_failed on content.artifacts
src/worker/persist.py — The content.persist handler: T3a, the digest check, the copy into the permanent store (#114)
src/worker/persist_reporter.py — blob_persisted / persist_failed on content.artifacts
src/worker/capture.py — The content.capture handler: validate, pace (fetch's HostPacer), render, store, publish (#138)
src/worker/capture_reporter.py — capture_stored / capture_failed on content.artifacts
src/worker/media.py — The content.media handler: refuse, fetch only what the outputs need, keep each output, the analysis rendition, publish (#362)
src/worker/media_plan.py — The outputs and keep-originals checks and the source classifier: YouTube, TVW → Invintus, Drive (refused), plain HTTP
src/worker/media_fetch.py — MediaFetcher: hop-by-hop HTTP to disk, paced, guarded and held; the Invintus lookup
src/worker/media_youtube.py — yt-dlp in a killable subprocess, every connection behind browser_egress.py's SOCKS guard
src/worker/media_tools.py — ffmpeg / ffprobe: the analysis-audio/1 recipe, the remux and stream-copy plans, tool versions
src/worker/media_store.py — ChunkedWriter (create-if-absent upload, chunked; copy_if_absent, a server-side copy one rewrite call at a time (#388); both stop-aware) and the Gate B seed index
src/worker/media_reporter.py — media_stored / media_failed on content.artifacts
src/worker/fetch_wiring.py — Fetch's wiring (#399): the guarded client and its driver (#95, #104, #216, #298), the AIA completer, the fetch loop, and the temp tree's sweep (#189)
src/worker/capture_wiring.py — Capture's wiring (#399): the one renderer it shares with a browser fetch, launched once when either wants it (#138, #63), and the capture loop
src/worker/persist_wiring.py — Persist's wiring (#399): its consumer, only when turned on (broker#64), and the loop from the temp store into the permanent one, captures kept with captures (#189)
src/worker/replicate_wiring.py — Replicate's wiring (#399): its consumer, on every host, and its loop over the temp and permanent stores, captures refused by name (#189); the writers come in from `run()` (#391)
src/worker/media_wiring.py — Media's wiring (#399): the boot reap and the slot clamp before the broker (#370, #371), then the client, fetcher, Gate B seams, the permanent store's kept writer (#388) and one handler for every slot
src/worker/checkout.py — Is this checkout main's code? Asked before a write identity is built (#52)
src/core/logging.py  — build_json_formatter() + ColorMessageFilter + configure_logging() + get_logger()
src/core/log_config.json — uvicorn --log-config; routes uvicorn's own loggers through that formatter
src/core/config.py   — Settings / env access (see Environment Variables)
scripts/        — co-pypi.sh + co_pypi_token.py + co_pypi_wheels.py + co_pypi_closure_diff.py (deploying-releases' co-pypi set, never edited), check_redis_floor.sh, rcli.sh, load_env.sh, deploy.sh (the deploying-releases core, never edited) + deploy_hooks.sh, notify_failure.sh, browser_exec.sh, seed_fetch.py, seed_capture.py, inflight.py, refresh_intermediates.py, rehearse_reconnect.sh, lint_hook.sh (runs the pre-commit hooks' tools from the dev venv, #368), ci_tested.sh (init-project-fastapi's tested-tree rule, never edited; ci.yml's merge-check)
scripts/rcli.sh  — sourced: valkey-cli (#256) with the URL's credential in REDISCLI_AUTH, never argv (#127)
scripts/load_env.sh — sourced: parses both env files into the shell, never runs them (#170)
scripts/notify_failure.sh — the OnFailure= handler's body: records the incident, dispatches it when configured (#94)
scripts/refresh_intermediates.py — rewrites `src/worker/certs/mozilla-intermediates.pem` from the CCADB; run by hand, reviewed as a PR (#298)
scripts/seed_fetch.py — the seed harness; publishes content.fetch to scratch streams, --watch tails the facts
scripts/import_gate_b.py — builds the media seed index from the staged Gate B cache, read-only; operator-run (#362)
scripts/backfill_kept_originals.py — copies media originals filed before #388 from the publication bucket into the permanent store, server-side, and writes Archiver's `kept_uri` manifest; dry run by default, operator-run (#406)
tests/          — Mirrors src/ structure; integration tests in `@pytest.mark.integration`
tests/ci/       — pins .github/: the Dependabot config, the action SHA pins, the runner, the uv cache prune, `--locked` (#76), the timeouts (#180), the per-commit concurrency group (#44), the OOM-suite step (#83), the browser job (#138)
docs/           — Reference docs; the Detail Docs index in AGENTS.md is the roster
docs/contracts/ — Normative contracts, linked to from sibling repos: the issuer-facing half of the wire, and the boundaries charter (what Replicator may become)
docs/plans/     — Implementation plans
deploy/         — Systemd unit + deployment config
```

## Bus Conventions

What each stream carries, and the reasoning behind each rule `AGENTS.md` states
in one line: [STREAMS.md](STREAMS.md).
