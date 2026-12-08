---
title: TLS certificate failures on the fetch path — bounded, not transient
date: 2026-12-08
status: approved 2026-12-08 (B; recovery split to #298)
issue: "#296 (epic #154)"
---

# TLS certificate failures on the fetch path

## Intent

A `content.fetch` whose origin fails TLS certificate verification is classed **transient** today.
Transient failures are exempt from the delivery ceiling, so the command retries every ~60 s with
no time limit. Two harms follow:

- The issuer hears nothing.
- The patching gate (`scripts.inflight`, #131) reads one more for each such command.

That's live now. Since 2026-12-08T13:00Z, `leg.wa.gov` has served its leaf certificate without
the intermediate. One URL is issued every 35 min, and each command fails on every reclaim. At
14:36Z the gate read 3, with deliveries at 95, 60 and 26.

A failed verification is the origin's configuration, and the origin sends the same chain on every
retry until its operator fixes it. The HTTP path should stop treating it as an outage.

### Goals

- A certificate-verify failure no longer keeps a command pending with no time limit.
- One misconfigured origin can't hold the patching gate shut.
- The HTTP and browser paths agree on this failure, or the doc says why they don't.

### Non-goals

- **Following the leaf's AIA URL** to fetch a missing intermediate (the issue rules it out). It's
  an outbound fetch #95's guard would have to cover, and it widens what a fetch may reach.
- **Revocation.** `revoked.badssl.com` fetches **200** today, because the HTTP path checks no
  OCSP or CRL. That's unchanged.
- **Handshake failures that aren't verification failures** (decision 1).
- **#173's post-handshake `ssl.SSLError`**, which stays transient.

## What was measured

Measured in scratch through the handler's own `_fetch`, with `build_fetch_client(Settings())`
(command scope, destination guard, body ceiling) and `AsyncFetchDriver`. Versions: `httpx` 0.29.0,
`httpcore` 1.0.9, OpenSSL 3.0.13. Script: `chain296.py`, which is not committed.

| URL | Exception at the bottom of the chain | `verify_code` | Today |
|---|---|---|---|
| `leg.wa.gov/...` (the live case) | `ssl.SSLCertVerificationError` | 20 (unable to get local issuer certificate) | transient |
| `incomplete-chain.badssl.com` | `ssl.SSLCertVerificationError` | 20 | transient |
| `expired.badssl.com` | `ssl.SSLCertVerificationError` | 10 | transient |
| `self-signed.badssl.com` | `ssl.SSLCertVerificationError` | 18 | transient |
| `untrusted-root.badssl.com` | `ssl.SSLCertVerificationError` | 19 | transient |
| `wrong.host.badssl.com` | `ssl.SSLCertVerificationError` | 62 (hostname mismatch) | transient |
| `rc4`, `dh480`, `tls-v1-0:1010` | plain `ssl.SSLError` (handshake alert, `BAD_DH_VALUE`, `UNSUPPORTED_PROTOCOL`) | — | transient |
| `revoked.badssl.com` | none: **200** | — | success |

**The chain** (every verify case is the same):

`TransientFetchError` →cause `httpx.ConnectError` →cause `httpcore.ConnectError` →**context**
`ssl.SSLCertVerificationError`.

- The last link is `__context__` only. httpcore's `map_exceptions` raises `from exc`, but the
  connection pool re-raises `raise exc from None` (`httpcore/_async/connection_pool.py:256`). That
  clears `__cause__` and sets `__suppress_context__`.
- **So a classifier must walk `__context__`.** One that follows `__cause__` alone finds nothing.
- Python reports leg.wa.gov as code 20. `openssl s_client`'s 21 is the same fault in that tool's
  words.

## Options

### A. A token: `tls_certificate`, terminal on the first failure

The failure closes on the first try as `fetch_failed`, with a new `FailureReason`.

- **For:** the most specific signal for the issuer. The gate is held only for the length of one
  fetch.
- **Against, 1: no grace.** An origin mid-rotation behind a load balancer, with one node holding a
  bad chain, closes on the first unlucky connection.
- **Against, 2: a host-side fault closes everything at once, blaming every origin.**
  - A broken trust store does this, and patch days upgrade `ca-certificates` on this host. So does
    clock skew, which shows up as codes 9 and 10.
  - Every fetch would close on its first try with a token that names the *origin*. That's the
    unrepairable wrong terminal fact #82 chose to avoid.
- **Against, 3: cross-repo work.**
  - An announcement to `content.fetch` issuers.
  - A courtesy amendment to co-core's `FetchFailedEvent` token docstring. It isn't a co-core
    release, since `reason` is a plain `str` and additive.
  - The same token in capture's `CaptureReason`, so the browser path agrees.
  - All of it needs the operator's consent.
- **A' (a variant): the token at the ceiling.** Retry to the ceiling, then close as
  `tls_certificate` instead of `handler_error`. That keeps B's grace and adds A's specificity. It
  needs a new loop arm, a "bounded" exception that carries its reason, since `_handle_unclassified`
  hard-codes `HANDLER_ERROR`. Plus all of A's cross-repo work.

### B. The browser's rule: left to the delivery ceiling (**recommended**)

On the HTTP path, a certificate-verify failure becomes a named, deliberately unclassified error. It
retries at the reclaim cadence up to `REPLICATOR_MAX_DELIVERY_ATTEMPTS` (5 by default, which is ~4
reclaims, ~4 min). Then it closes as fact + DLQ with `handler_error` (+ `attempts`).

- **This is already the browser path's rule.** `src/worker/browser.py:95-100` (#138 CR 15) leaves
  `ERR_CERT_*` to the ceiling, "neither retried forever … nor guessed terminal". So capture and a
  `render="browser"` fetch of the same URL close this way today. **Under B the two paths agree.**
  The issuer reference's browser section ("Everything else behaves as over HTTP") becomes true for
  certificates, and needs no edit.
- **The house pattern for it:** `RenderDeadlineError` and `BrowserKilledError` are named errors
  outside every loop arm, so the ceiling closes them.
- **No new token, no announcement, no cross-repo work.**
- **Grace:** an origin fixed within ~4 min still succeeds, and so does a load-balancer node with a
  bad chain on one reclaim.
- **Cost, 1:** the issuer sees `handler_error`, the token that says least. The cause is in `detail`
  (which the issuer must never branch on), on the DLQ frame, and in the journal.
- **Cost, 2: a host-side fault still closes everything**, after ~4 min rather than at once. That's
  true of any host fault that surfaces as an unclassified error. Today's behaviour for the same
  fault is an unbounded pending set that is silent and holds the gate shut, which is no better.

### C. Gate-side: `scripts/inflight.py` skips commands waiting out a transient failure

This narrows the patching symptom only. The issuer still hears nothing, with no time limit, so
C fails the first goal on its own.

As an addition to A or B, it isn't needed:

- Under either, one broken origin holds the gate for at most ~4 min per command.
- patching-hosts already treats a non-zero reading as "let the work drain, then gate again", and
  the reboot chain re-reads the gate for up to 60 s.
- C would also weaken #131's rule, which counts this consumer's own entries and nothing cleverer.

**Not recommended**, alone or as an addition.

### Recommendation

**B.** It meets all three goals in Replicator alone, before the Tue 2026-12-15 14:00Z window. It
matches a rule the browser path already chose for the same failure. And it keeps the grace that
makes a host-side fault survivable.

**A' is the follow-up if an issuer asks to act on this failure specifically.** Moving from
`handler_error` to a token later is additive, plus an announcement.

## The decisions (under B)

### 1. What's covered: `ssl.SSLCertVerificationError`, found by type

- **In scope:** any `ssl.SSLCertVerificationError` in the exception's chain. The walk follows
  `__cause__`, then `__context__`, guarded against cycles. It's found from both `_fetch` arms:
  `httpx.HTTPError` (the measured `ConnectError`) and the raw `ssl.SSLError` arm (#173's).
- **The type, never the message text, and every `verify_code`.** Expired, self-signed, untrusted
  root, incomplete chain and hostname mismatch are all "the origin's TLS is misconfigured".
- **Out of scope:** a plain `ssl.SSLError` at the handshake (cipher, protocol, alert) stays
  transient. That family includes `SSLEOFError` and resets, which really are transient, and it
  couldn't be split without parsing reason strings. Its deterministic members (an origin that
  only speaks TLS 1.0) still retry forever. That's recorded as a limit.

### 2. The error: `CertificateVerifyError(RuntimeError)`, in `src/worker/handler.py`

- **Not a subclass** of `TransientError`, `PermanentError` or `CompletedWithoutBlobError`, and not
  a `ConnectionError`. A test pins that it reaches the loop's `except Exception` arm.
- **Message:** `<url>[ (redirected to <hop>)]: the origin's TLS certificate failed verification
  (verify_code <n>: <message>)`. This is the fact's `detail` and the DLQ frame's error. The hop is
  named when a redirect landed on the broken host (CR 1): httpx attaches each hop's request to its
  `RequestError`.
- **Raised `from` the original httpx error**, so the journal's traceback keeps the whole chain.

### 3. The journal

The unclassified arm logs `unclassified failure — leaving the message pending for redelivery`
(WARNING, with a traceback) on each attempt below the ceiling. At the ceiling it logs `unclassified
failure hit the delivery ceiling`. That's about four tracebacks per command, against today's
unbounded run of warnings. No new log line.

### 4. The contract docs

- **`content-fetch-outcome-reference.md`:**
  - Row `:159` (the transient row) excludes certificate failures.
  - Row `:161` (the unclassified row) gains "a TLS certificate that fails verification (#296)".
  - `:180` already counts the unclassified row among the closing ones, so it stays.
  - The "still retrying" paragraph at `:248` is left alone: the doc is at 9986 of its 10000-token budget, and row `:159` already excludes the case.
- **`docs/STREAMS.md` and `docs/CONVENTIONS.md`: no change.** STREAMS' fetch-outcomes line
  classifies by status only, and CONVENTIONS' classification bullets are about broker errors.
- **The issuer reference: no edit**, since it's over budget (#294) and the browser sentence becomes
  true.
- **`FailureReason`: no edit.**

### 5. What the deploy does to the backlog, and where the DLQ volume goes

- **At the restart,** every pending leg.wa.gov command is already past the ceiling: 3 at 14:36Z,
  and about 1.7 more an hour until the deploy. Each closes on its first reclaim, one fact
  (`handler_error`, `attempts` = its count) and one `content.fetch.dlq` entry per command. They're
  counted at the deploy.
- **While the origin stays broken,** each new command dead-letters ~4 min after it arrives. That's
  about 41 a day, replacing an unbounded pending set.
- **The DLQ is ours to drain** (broker#12, #86). The broker's probe copies each entry to
  `dlq-evidence/` on its first tick above zero, then: triage, close, and `XDEL` one at a time
  (`docs/COMMANDS.md`).
  - Broker writes are handed to the operator here. So the readback on #296 gives the count and the
    exact `XDEL` commands, and doesn't run them.
  - The issuer seeing `handler_error` repeatedly for one URL is the signal to stop issuing it until
    the origin is fixed. That's the issuer's policy, not Replicator's.

### Charter check (`replicator-boundaries.md`)

- Classifying a fetch's own failure is fetch mechanics, so it's Replicator's.
- No state, no coordination, no domain vocabulary.
- No payload field changes, so `test_boundaries.py` is untouched.

## Tests (TDD, each red first; nothing reaches the internet)

**`tests/worker/test_handler_tls.py`**, through `build_fetch_client`'s stack with
`httpx.MockTransport`, as #173's tests already do:

- **The measured chain, parametrized over codes 10, 18, 19, 20 and 62.** It's built the way
  httpcore builds it: the `SSLCertVerificationError`, re-raised `from None` as
  `httpcore.ConnectError`, wrapped `from` that in `httpx.ConnectError`. It raises
  `CertificateVerifyError`, not `TransientFetchError`, and publishes nothing.
- **A raw `SSLCertVerificationError`** (the `ssl.SSLError` arm) does the same.
- **A plain handshake `ssl.SSLError`** behind the same `ConnectError` chain stays
  `TransientFetchError`. That's the regression guard for decision 1's boundary. #173's two tests run
  unchanged.

**The loop** (`tests/worker/test_loop*.py`, whichever already covers `_handle_unclassified`):

- `CertificateVerifyError` below the ceiling → `Outcome.RETRY`, with no fact.
- At the ceiling → fact `handler_error` + `attempts`, and a DLQ entry.
- It isn't an instance of `_TRANSIENT_ERRORS`, `PermanentError` or `CompletedWithoutBlobError`.

## Commits (one branch, `296-tls-verify`; one PR, `Closes #296` after the readback, or `Refs`)

1. `#296 docs: add design doc for TLS certificate failures on the fetch path`
2. `#296 fix: a certificate-verify failure rides the delivery ceiling`
3. `#296 docs: the certificate row in the fetch outcome reference`

The PR merges as a merge commit, with a pause for the operator first. Before `scripts/deploy.sh`:
pull the main checkout, then take the rollback SHA from `readlink /srv/replicator/live`, and pause
again. Readback on #296: `scripts.inflight` → 0, the leg.wa.gov commands closing in the journal,
and `XLEN content.fetch.dlq`.

## Accepted limits

- **`handler_error` says least.** The cause is only in `detail`, the DLQ frame and the journal.
  A' is the upgrade path.
- **A host-side TLS fault closes every fetch after ~4 min.** Examples: a broken trust store after
  a `ca-certificates` upgrade, or clock skew. No per-host or per-origin heuristic tells the two
  apart.
- **Deterministic non-verification handshake failures still retry forever** (decision 1).
- **No revocation checking** on the HTTP path, unchanged.
- **~41 DLQ entries a day** while leg.wa.gov stays broken, each drained by hand.

## Verification debt (expected)

- The certificate chain in tests is built by hand from the scratch measurement, not from a live
  TLS origin (no `trustme`, and the guard refuses loopback).
- **Whether a `render="browser"` fetch of leg.wa.gov succeeds** is not measured. Chromium may chase
  AIA through the guard's proxy. That would be an issuer-side workaround, not a decision here.
