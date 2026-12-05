---
title: Browser fetch wait — honour ContentFetchCommand.wait after load
date: 2026-12-05
status: approved 2026-12-05 (all recommendations; call 11 as A)
issue: "#285 (epic #154)"
---

# Browser fetch wait

## Intent

A `render="browser"` fetch stores the DOM at the `load` event (#63). A page that renders after
`load` is then stored half-built or empty. Archiver's case (#285, 2026-12-04) is a Blazor Server
page whose table arrives over SignalR. Its revisions went from full, to header-only stored as a
content change, to a `processing_failed` extraction error. With `networkidle` it loaded full 5 of
5 times, in 1.4–1.9 s.

co-core **0.54.2** (cannobserv#820) adds `ContentFetchCommand.wait: CaptureWait | None`. It is
capture's grammar (`networkidle`, `selector`, `delay`), and `None` means today's behaviour. Its
coordinator's comment on #285 (05:46Z) settles the open box: a `wait` beside `http` or `None` is
**refused**, not ignored. Watcher (watcher#486) and Archiver (archiver#615) don't set it until
this repo announces support.

Built from the coordinator's pre-flight brief (issuecomment-7432896989) and the corrections posted
at pickup (issuecomment-7432948590).

### Goals

- A browser fetch with `wait` set waits for it after `load`, bounded by the existing per-stage
  bound. A condition still unmet at the bound **fails the fetch** and stores nothing.
- The pre-request refusals co-core lists, as `invalid_request_options`.
- **Capture's wait behaviour is unchanged**: same refusals, same messages, same outcomes. Its
  existing tests stay green and untouched.
- `wait = None` is today's browser fetch, byte for byte, and `http` is untouched.
- The pin moves to `>=0.54.2,<0.55`, and the two contract references gain the rows.

### Non-goals

- A per-condition timeout. co-core carries none, and it would be a future additive field.
- Echoing `wait` on the facts, by #272's rule (facts echo identity, not request options).
- Changing capture's classification of an unmet `load`, which stays `wait_timeout` on capture.
- Posting on Watcher or Archiver. The coordinator relays the announcement (decision 9).

## Review of the brief against the code

Measured against `origin/main` `e574462`. Every line reference held to within a line. The index
top is 0.54.2 with the bound opened to `<1`. The closure diff reproduces (`changes.py` is the
only real change). Production's journal shows 8 browser fetches in 24 h, all with
`request_timeout_seconds: null`. Five corrections, each folded into a decision below:

| Brief | Correction | Here |
|---|---|---|
| (none) | `FetchContent` has no `wait`, and `Fetcher` is also the HTTP driver's protocol. The wait needs a way into `BrowserFetcher` | Decision 10 |
| 4 | `WaitTimeoutError` covers both `load` and the condition (`.stage`), and capture maps both to `wait_timeout`. The fetch's asymmetry has to branch on `stage` | Decision 4 |
| 3 | co-core says `invalid_request_options` is refused "before any request is sent". An unparseable selector is only found after the navigation | Decision 11 (an operator call) |
| 7 | The failure line (`reporter.py:132`) has no `"render"` and never sees the command | Decision 7 |
| §4 | Four more pin sites: `AGENTS.md:29`, `DEPENDENCIES.md:97,101`, the manifest's `dependency-contract` description, and `test_dependency_index.py:63` | The pin move |
| 8 | The issuer **contract**'s command table needs a `wait` row. That row is the support statement, as `render`'s was | Decision 8 |

## The decisions

Approving the doc approves each recommendation. Decision 11 is the one with a real alternative.

### 1. One validator for both paths

Capture's `_wait` (`capture.py:187`) moves beside `Wait` in `browser.py` as
`wait_condition(wait, bound, *, invalid, ceiling)`, with `WAIT_KINDS` moving with it. `invalid`
is the caller's error factory (`PermanentCaptureError(…, INVALID_REQUEST_OPTIONS)` or
`PermanentFetchError(…, INVALID_REQUEST_OPTIONS)`). `ceiling` is the noun in the over-bound
message: capture passes `"capture ceiling"`, so its text stays byte-identical. The fetch passes
`"browser fetch's wait bound"`. The checks are unchanged: kind in `WAIT_KINDS`, a selector that
isn't blank, and a delay that is finite, over 0 and `<= bound`.

capture.py keeps a thin `_wait` that calls it, so `render_request` and its tests don't move.
`capture.WAIT_KINDS` stays importable as a re-export.

### 2. `wait` beside `http` or `None`: refused

This goes in `_request_options`, **after** `_request_render`, so every existing rule fires first,
in co-core's order. The detail reads `wait beside render='http': a plain request has no page to
wait on`. It is terminal, with `status_code` and `attempts` unset, like every refusal there.

### 3. The bound is the existing per-stage bound

`timeout_seconds` when it's sent, else `REPLICATOR_CAPTURE_MAX_WAIT_SECONDS` (30): the bound
that already covers `commit` and `load` (browser-fetch design, *Deadline*). The validator gets
the same number the fetcher uses, from one helper, so the two can't drift. Refused
`invalid_request_options`: an unknown kind, a blank or missing selector, and a `delay` that is
non-finite, ≤ 0 or over the bound. The `delay` check uses **this command's** bound, so a
`timeout_seconds: 5` refuses `delay: 10` even though 30 would admit it.

### 4. Unmet condition → `wait_timeout`, terminal, nothing stored

`FailureReason.WAIT_TIMEOUT = "wait_timeout"` is a new token on `content.blobs`, and it's
additive. Older consumers already treat an unknown `reason` as opaque (co-core's
`FetchFailedEvent`). It's terminal as on capture, because a retry is a whole render on the serial
path and the page that missed once mostly misses again. The issuer's remedy is a longer
`timeout_seconds` or a different condition.

`BrowserFetcher` maps `WaitTimeoutError` **by `stage`**:

- `"load"` re-raises unclassified, as today (operator call 4 of #63). It rides the delivery ceiling
  to `handler_error`.
- `"networkidle"` and `"selector"` become `PermanentFetchError(reason=WAIT_TIMEOUT)`. The detail
  names the stage and the bound.

`delay` can't time out: it's a sleep, and the validator already checked it against the bound.

**The asymmetry is deliberate and goes in the reference:** an unmet `load` is `handler_error`,
and an unmet condition is `wait_timeout`. Retrofitting `load` onto the new token would change an
outcome issuers already read, for no case anyone has.

### 5. The deadline can pre-empt it

Three stages (`commit`, `load`, the condition) are each bounded by the per-stage bound, inside
`REPLICATOR_MAX_FETCH_SECONDS`. At the defaults, 3 × 30 + 30 = 120 fits, which the boot check at
`config.py:732` already enforces. It already counts the condition, so its text doesn't change. An
issuer `timeout_seconds` over 30 can make the deadline fire first. That outcome is
`RenderDeadlineError` → `handler_error` after the retries, not `wait_timeout`, and still nothing
is stored. Written down as a row; nothing is clamped silently (#11).

### 6. Order in `_load`

1. Navigate (`commit`). A non-2xx returns unwaited, as today.
2. `load`.
3. `document.contentType` check.
4. **The condition** (new). It comes after the type check, so a JSON viewer is `not_fetchable`
   and doesn't sit out a selector wait into `wait_timeout`. A download already raised at step 1.
5. The size check, then serialize. Both come after the condition, so they measure the document
   the condition admitted, which is the one stored.

`LoadRequest` gains `wait: Wait | None = None`. `max_wait_seconds` now bounds all three stages.
`_condition` is reused as-is, so `InvalidSelectorError` and the timeouts come from the same code
capture runs.

### 7. The journal

`"wait": <kind or null>` goes on the "stored a blob" line, beside `"render"`, as capture does
(`capture.py:151`). The idle check's `"render": "browser"` grep is unaffected. **The failure line
gets nothing new**: `reporter.py`'s "published fetch_failed" never sees the command, and `detail`
already names the stage, so threading the command in for one field isn't worth it.

### 8. The contract docs

- **Issuer contract**, command table: a `wait` row, **"Honoured since #285"** (co-core ≥ 0.54.2),
  under `browser` only, linking the reference. That row is the support statement. The `render`
  row's "the page's DOM at `load`" becomes "at `load`, or at `wait`".
- **Issuer reference**, "`render`": "There's no wait condition" becomes a `wait` paragraph (the
  kinds, the bound, nothing stored on a timeout). Three refusal rows: `wait` beside a non-browser
  `render`; an unknown kind or a blank selector; a delay that isn't a positive finite number or is
  over the bound. Two rows in "Outcomes that differ": `wait_timeout`, and the deadline row from
  decision 5. The unparseable selector row depends on decision 11. One clause on the
  discontinuity paragraph: **adding, removing or changing `wait` is a fingerprint discontinuity**,
  like a mode change. The version list gains **v0.54.2**, worded like `render`'s: an older
  consumer stores at `load`, which is why co-core's MUST waits.
- **Outcome reference**: the taxonomy gains a `wait_timeout` row, and the "Unsendable" row names
  `wait`. The "unclassified" row keeps "an unmet `load`". `FailureReason`'s docstring mirrors
  the token, since the two are edited together.
- `ENVIRONMENT.md`'s `REPLICATOR_CAPTURE_MAX_WAIT_SECONDS` line already says "and the wait
  condition", so it's untouched. `ARCHITECTURE.md`'s `browser_fetch.py` line gains "after the
  wait condition, if any".

### 9. The announcement

This comes after the deploy is verified. A comment on #285 says `wait` is honoured from build
`<sha12>`, with the outcome rows in one paragraph. The contract's "Changing this document" rule
calls for an announcement on the issuer trackers; that's the coordinator's relay to watcher#486
(and onward to archiver#615), with the operator's consent. This branch drafts both replies and
posts neither.

### 10. How the wait reaches the browser (new)

`RequestOptions` gains `wait: Wait | None`, already validated. `_select_fetcher` returns
`browser_fetcher.waiting(options.wait)`, a `Fetcher` bound to this command's wait, instead of
the bare `browser_fetcher`. `BrowserFetcher.execute(effect)` keeps its signature. `Fetcher`,
`FetchContent` and `_fetch` (with its deadline and its httpx arms) don't change.
`build_handler`'s `browser_fetcher` parameter is typed by a small protocol (`waiting(wait) ->
Fetcher`), which the test fakes implement in two lines.

Alternatives: branch in `_fetch` to pass `wait=` to the browser only, which teaches the shared
seam about one implementation; or subclass co-core's `FetchContent`, which is a frozen co-core
class this repo shouldn't extend.

### 11. An unparseable selector (operator call)

Chromium rejects a selector only inside `wait_for_selector`, which is after the navigation and
`load`, so the origin has already been asked. It can't be parsed before the launch: Playwright's
selector engine takes `text=`, `>>` and more, not only CSS. co-core's `FetchFailedEvent` says
`invalid_request_options` is refused "before any request is sent", and calls the unset
`attempts` "a property of the token".

- **A (recommended): `invalid_request_options`, as on capture,** with `status_code` and `attempts`
  still unset. Written down as the one case that arrives after a request: a row in "Outcomes that
  differ". The issuer's remedy is the token's own (fix the command, re-issue), and it's what
  capture already says for the same selector. For co-core: a one-clause amendment to the
  docstring, as a note for the coordinator. No cannobserv issue is filed from here.
- B: `not_fetchable`. That's wrong, because the URL is fine.
- C: unclassified, giving `handler_error` after ~4 min of whole renders. The issuer learns nothing
  it can act on.

### Charter check (`replicator-boundaries.md`)

- How long to wait before reading a page is fetch mechanics, so it's Replicator's. The bound is
  Replicator's, as co-core's text says.
- `wait` is a request option that's read and branched on, like `render`. It isn't an echoed
  identity field, so `test_boundaries.py`'s carve-out is untouched.
- A selector is an opaque CSS string handed to the browser. Nothing in it is read as domain
  vocabulary.

## The pin move

All three of `co-core`, `co-core-aio` and `co-core-sync` go to `>=0.54.2,<0.55`. The pyproject
comment carries the closure diff verbatim, as is the house pattern. `bash scripts/co-pypi.sh uv
lock` updates the lock. The skew line goes in `docs/DEPENDENCIES.md`. The other pin sites move
with it: AGENTS.md, the manifest description (then `codebase_update`), and the
`test_dependency_index.py` docstring. The worktree has **its own venv** (#114).

## Tests (TDD, each red first)

- **`test_browser.py`**: `wait_condition` covers every refusal, with both callers' messages. With
  a fake page, `_load` runs in order (load → type → condition → size → content); a non-2xx never
  waits; a non-document never waits; `wait=None` makes the same calls as today.
- **`test_handler_render.py`**: `wait` beside `http`/`None` is refused after the existing rules
  (a command that breaks both reports the earlier rule). Unknown kind, blank selector, a delay over
  the default bound, and a delay over a smaller `timeout_seconds` are refused. A valid `wait` under
  `browser` reaches the browser fetcher as a `Wait`. `"wait"` appears on the stored line.
- **`test_browser_fetch.py`**: `waiting(w)` passes `w` on the `LoadRequest`. A condition-stage
  `WaitTimeoutError` becomes `wait_timeout`, terminal, with nothing stored. A `load`-stage one
  stays unclassified. `InvalidSelectorError` becomes `invalid_request_options` (per decision 11).
- **`test_browser_real.py`** (the CI `browser` job): a page that adds `#ready` after `load` is
  stored **with** it under a `selector` wait, and `networkidle` holds too. A selector that never
  appears is `WaitTimeoutError("selector")`.
- **`test_errors.py`** (or wherever the token list is pinned): `wait_timeout` is in
  `FailureReason`, and its docstring mirrors the outcome reference.
- **Capture**: `test_capture.py`'s wait tests run unchanged.
- **The pin**: `test_co_core_pin.py` / `test_dependency_index.py` move with the specifier.

## Commits (one branch, `285-browser-fetch-wait`; one PR, `Refs #285`)

1. `#285 docs: add design doc for the browser fetch's wait condition`
2. `#285 chore: raise the co-core floor to 0.54.2` (pin, lock, pin sites)
3. `#285 refactor: share capture's wait validator with the browser fetch`
4. `#285 feat: honour ContentFetchCommand.wait on a browser fetch`
5. `#285 docs: the wait rows in the fetch contract and references`

The PR merges as a merge commit, **after #288 deploys**: rebase first, then take the rollback SHA
from `readlink /srv/replicator/live` just before `scripts/deploy.sh`.

## Accepted limits

- **An unmet `load` and an unmet condition get different tokens** (decision 4). The reference
  says so.
- **A `timeout_seconds` over 30 can turn a `wait_timeout` into `handler_error`**, because the
  deadline fires first (decision 5). Nothing is stored either way.
- **`networkidle` on a page that never goes idle** (a long poll, a ticker) is a `wait_timeout`
  every time. That's the issuer's condition to change; `selector` is the precise one.
- **An unparseable selector costs one origin request** before it's refused (decision 11).

## Verification debt (expected)

- A production browser fetch with `wait` won't arrive until Watcher ships watcher#486, which waits
  on the announcement. Until then the CI `browser` job stands in for the live check.
