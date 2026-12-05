# The `content.fetch` issuer reference

**Status:** normative, and a companion to
[`content-fetch-issuer-contract.md`](content-fetch-issuer-contract.md). Everything here binds
Replicator's behaviour exactly as the contract does — this file is not commentary.

**What is here rather than there.** The contract carries what an issuer must *do*: the frame,
the command, the eight MUSTs, and the guarantee/non-guarantee pair. The two references carry
what an issuer *looks up*, and they divide mostly on the direction of the traffic. **This file is the
request half** — the header and timeout rules it consults when a command is refused, the envelope
and what its key is for, the pacing to expect, which co-core version carries what, what losing the
`command_id` map costs, and the trust posture the whole capability
rests on. The **outcome half** is
[`content-fetch-outcome-reference.md`](content-fetch-outcome-reference.md): both facts field by
field, the reasoning behind the enriched `blob_available` fields, the condition-by-condition failure taxonomy, the conditions that
report nothing, the dead-letter queue, and the mechanisms behind several of the MUSTs. The split
exists so the contract stays short enough to read start to finish and neither reference has to be
read start to finish to answer one question; all three are normative, and a rule does not become
advisory by living in any of them.

**Changing this document.** The same rule the contract states applies, and it covers the *guidance*
here as well as the rules: a change to the refusal rules, to the trust posture, or to what an
issuer is told to do about either is announced on the issuer repos' trackers in the same change that
edits this file — see [the contract](content-fetch-issuer-contract.md) for how to pick the issue.
Guidance is the half an issuer actually implements, so "the rules did not change" is not a reason to
skip the announcement.

---

## Request options: what Replicator will send, and what it refuses (#11)

Set on the command, in [`ContentFetchCommand`](content-fetch-issuer-contract.md#the-command).

`headers` and `timeout_seconds` shape the individual fetch. Both are optional and both default to
`None`, which means **exactly** the pre-#11 behaviour: the fetcher's own `user-agent` and its 30 s
timeout, byte for byte. An issuer that sends neither is unaffected by any of the following.

**Header names are lower-cased before the merge, and the issuer wins.** The fetch driver merges
`{"user-agent": <default>, **your headers}` as a plain, case-*sensitive* dict. Without the fold a
capitalized `User-Agent` leaves both keys in the mapping and httpx sends **two** `User-Agent` field
lines — the default first, yours second — leaving the origin to decide which applies. Folding first
is what makes "issuer wins" a rule rather than a coincidence. Send `User-Agent` or `user-agent`;
either way exactly one line goes on the wire and it carries your value.

**Surrounding whitespace is dropped from a value** and nothing else is: RFC 9110 excludes OWS from
a field value in the first place, so `"  text/html  "` is sent as `text/html`. Nothing *inside* a
value is touched.

**Everything below is refused, not adjusted.** A refusal is a terminal
`fetch_failed` · `invalid_request_options` plus the DLQ, arriving before any request goes out — so
a refused command never reaches the origin at all. The reject-rather-than-fix posture is the same
one [the `blob_available` passthroughs](content-fetch-outcome-reference.md#the-enriched-blob_available-fields) take: a header
Replicator silently dropped, or a timeout it
silently shortened, is a change to your fetch that you cannot see and cannot account for in your
own fingerprints.

| Refused | Why |
|---|---|
| `connection`, `keep-alive`, `proxy-connection`, `te`, `trailer`, `transfer-encoding`, `upgrade` | Hop-by-hop (RFC 9110 §7.6.1) — they describe one connection, which httpx and h11 own |
| `host`, `content-length` | Not hop-by-hop: httpx derives both. Overriding `host` addresses one origin while contacting another |
| Any `proxy-*` header | Configures the hop rather than the request |
| A name that is not an RFC 9110 token | `user agent`, `user:agent`, an empty name, anything non-ASCII — and a name with surrounding whitespace, which RFC 9110 forbids before the colon and which is therefore malformed rather than trimmable |
| A value with any byte outside `\x20`–`\x7e` | Printable US-ASCII and SP only. Excludes CR, LF, NUL, every other control character, HTAB, and all of `obs-text` (`\x80`–`\xff`) — narrower than RFC 9110 permits, deliberately. A CRLF here is request splitting |
| Two names differing only in case | Folding them would silently discard one. Refused even when the values agree — the rule is about the shape, not the values |
| More than **32** headers, or more than **8192 bytes** of them | 8 KiB is the common origin-side limit (nginx, Apache), so past it the far end answers an opaque 400. The constants in [`src/worker/headers.py`](../../src/worker/headers.py) are authoritative. Since #216 both bounds cover `headers` and `credential_headers` together |
| `timeout_seconds` that is zero, negative, NaN, or infinite | Not a duration |
| `timeout_seconds` over `REPLICATOR_MAX_FETCH_TIMEOUT_SECONDS` (default **120**) | Replicator's consume path is serial, so your timeout is a lien on every *other* issuer's commands too. Ask an operator if 120 s is genuinely too short for a target. It bounds each *operation* (the connect, each read); the whole fetch is bounded by `REPLICATOR_MAX_FETCH_SECONDS` (default **120**, never less than this), and a fetch past that is retried, not refused (#104) |

**Neither field touches identity.** They ride inside `payload`, not the envelope: `command_id`
remains the sole dedupe key and the sole correlator. Two commands differing only in options are two
fetch occasions (MUST-1 unchanged); a *redelivery* carrying different options is still the same
command and is still deduped.

### `render`: the browser mode (#63)

**Honoured since #63** (co-core ≥ 0.40.1, cannobserv#602). `None` and `"http"` are one path,
today's fetch, byte for byte. `"browser"` loads the page in the confined renderer
[`content.capture`](content-capture-issuer-contract.md) uses, and stores the **document as it
stands at the `load` event**: the doctype plus the serialized DOM, so whatever the page's scripts
wrote by then. Content a script adds after `load` isn't in it unless the command carries a
[`wait`](#wait-the-condition-after-load-285). Like the other options, `render` plays no part in identity, and the facts
don't echo it: join on `command_id`.

**Refused before any request goes out** (`invalid_request_options`, terminal, `status_code` and
`attempts` unset):

| Refused | Why |
|---|---|
| Any `render` other than `None`, `"http"` or `"browser"` (exact, so `"HTTP"` and `""` too) | What `ContentFetchCommandEmit`'s `RenderMode` admits, and no more |
| `If-None-Match` or `If-Modified-Since` beside `"browser"`, in any case | A rendered page has no upstream validator to replay (cannobserv#602 decision 3) |
| Any other header but `user-agent` beside `"browser"` | It would either go to every host the page contacts, `Authorization` included, or silently drop off at the first redirect. Neither is a request you asked for |
| A `wait` beside `render` `None` or `"http"`, checked after the rows above (#285) | A plain request has no page to wait on (cannobserv#820) |
| A `wait` `kind` but `networkidle`, `selector`, `delay`; a blank `selector`; a `delay` not finite, not over 0, or over [the bound](#wait-the-condition-after-load-285) | What `CaptureWaitEmit` admits, and the bound |

**What a `browser` fetch does with the rest:**

- **`user-agent`** becomes the browser's own UA, on the document and every request the page
  makes. Without one, it's Chromium's `HeadlessChrome`.
- **`timeout_seconds`** bounds the navigation's first response, `load` and the `wait`, each. The default is
  `REPLICATOR_CAPTURE_MAX_WAIT_SECONDS` (30). The whole render, including any wait for the browser
  (one render at a time, shared with capture), sits inside `REPLICATOR_MAX_FETCH_SECONDS`, so a
  large `timeout_seconds` (over 30, with a `wait`) lets that deadline fire first.
- **Pacing** is unchanged: one request to the URL's host, against the same per-host pacer.
  The page's subresources aren't paced.

**What the success fact says** under `browser`:

- `media_type` is `text/html` or `application/xhtml+xml`, the browser's reading of the document,
  which sniffs a missing header.
- `content_type_raw` is that type plus `; charset=utf-8`, because it **describes the stored bytes,
  not the origin's response**. The document is re-serialized as UTF-8, and it keeps the origin's
  own `<meta charset>`. A conforming parser takes the charset from `content_type_raw`. One that
  only sniffs the `<meta>` mis-decodes non-ASCII.
- `etag` and `last_modified` are always `None`.
- `final_url` is where the document landed, script-driven navigations included.
- `status_code` is the navigation's final response, as over HTTP.

**Outcomes that differ from HTTP's**, all on [the outcome reference's](content-fetch-outcome-reference.md#failure-taxonomy-what-happens-and-what-the-issuer-sees)
existing tokens:

| Condition | Outcome |
|---|---|
| A download (a PDF, `Content-Disposition: attachment`) or a document that isn't HTML / XHTML (JSON, text, an image, XML) | `not_fetchable`. Chromium only *views* those, so their DOM is a viewer's wrapper, never the resource. Fetch such a URL with `"http"` |
| `load` not reached within the bound, or the render still running at `REPLICATOR_MAX_FETCH_SECONDS` | retried to the delivery ceiling, then `handler_error`, rather than retried indefinitely: each retry is a whole render on a serial consume path |
| The `wait` condition unmet at the bound (#285) | `wait_timeout`, terminal, **nothing stored**. An unmet `load` stays the row above |
| A `selector` the browser can't parse | `invalid_request_options`, **the one that comes after a request**: the browser parses it only once the page has loaded |
| A 304 | Unreachable. Validators are refused, and Chromium aborts an uncached 304 rather than returning it, which ends as `handler_error` |
| **No browser on this worker** (`REPLICATOR_BROWSER_FETCH_ENABLED` off, or the browser failed its boot check) | **Never fetched over HTTP.** Retried at the reclaim cadence, silently, like a blob tree over its ceiling. A restart that fixes the browser resumes it; MUST-6's reaper is the backstop |

Everything else behaves as over HTTP: 4xx `http_status`, transient 5xx / 408 / 429 with the
pacer's escalation, and `too_large` on the document. So does `destination_refused`, which the guard
checks on **every connection the page opens**, not only on the URL and its redirect hops.

**A mode change is a fingerprint discontinuity.** Rendered bytes differ from HTTP bytes for the
same URL, so the first fetch after a flip reads as a content change. **So is a `wait` change.**
Whether to re-baseline is the issuer's call (archiver#379).

### `wait`: the condition after `load` (#285)

**Honoured since #285** (co-core ≥ 0.54.2, cannobserv#820), under `"browser"` only: capture's
`CaptureWait`. `networkidle` is no connections for 500 ms (a page that never goes quiet never
meets it), `selector` is that element **visible**, and `delay` waits `seconds`. The bound is
`load`'s: `timeout_seconds`, else 30. **Unmet at the bound, the fetch fails `wait_timeout` and
nothing is stored**: that page can't be told from one that met its condition. The wait comes after
the type check (`not_fetchable` first) and before the size check. Not in identity, not echoed.

### `credential_headers`: fetch credential references

**What it is.** `credential_headers` (co-core **0.51.1**, cannobserv#577; #216) maps a header name to a
`fetch-<role>` **reference**, e.g. `{"X-Api-Key": "fetch-wa-leg-api"}`. The reference names a
binding an operator provisioned on Replicator's host; the binding holds the value. **The value never
travels on the bus**, and Replicator never echoes it: not on a fact, not in `detail`, not in the
journal. `None` and `{}` both mean no credential, which is today's path, byte for byte.

**A reference resolves only where it was provisioned.** Agree the binding with the Replicator
operator before emitting the reference; until then every such command closes `credential_unknown`.
A binding pins three things, and a command can widen none of them:

- **the header** it rides. A command naming another header for the reference closes
  `credential_refused`: an in-scope endpoint that echoes request headers must not be handed the
  value under a header it reflects;
- **the hosts** it may reach, exactly: no wildcard, no subdomain, compared in punycode;
- **`https` on port 443**, the only scheme and port a credential is sent to.

**Scoped per hop, and refused rather than stripped (C2, C3).** Every redirect hop is checked against
every credential on the command, before the hop is sent. A hop out of scope closes the command
`credential_refused`; it is **never** sent without the credential instead, because a fetch that
quietly went out anonymous is a different fetch from the one you asked for. A hop that is out of
scope *and* in a range the destination guard refuses reports `credential_refused`: the scope is
checked first, with no DNS lookup.

| Refused | Token |
|---|---|
| A credential name that `headers` would refuse (not a token, hop-by-hop, derived, `proxy-*`) | `invalid_request_options` |
| A name in both `headers` and `credential_headers` (E3), or twice by case (E4) | `invalid_request_options` |
| `user-agent`, `if-none-match` or `if-modified-since` as a credential name (E5) | `invalid_request_options` |
| Any credential under `render="browser"` (E1): a browser sends a header to every host the page contacts | `invalid_request_options` |
| The header count, or the byte total **with the resolved values counted**, over the bounds above | `invalid_request_options` |
| A reference off `fetch-<role>`, never provisioned, or dropped at the host's boot | `credential_unknown` |
| A header other than the one the binding pins | `credential_refused` |
| The URL, or any redirect hop, not `https`, not on port 443, or not one of every binding's hosts | `credential_refused` |

All are terminal with `status_code` and `attempts` unset, and arrive before the request (or the hop)
goes out. `detail` names the header and the reference, never the value; a reference off the rule isn't
quoted at all, because the likeliest wrong value where a reference belongs is a pasted secret. Like
`invalid_request_options`, both credential tokens are decided from the command and the host's table, so
re-issuing the same command is refused identically until one of them changes: fix the policy, or ask
the operator to provision the binding. An origin's 401 or 403 when a credential **was** sent stays
`http_status`.

**What a binding cannot prevent: reflection.** An in-scope origin that echoes the request header into
its response body puts the value in the stored blob, which `blob_available` announces cluster-wide.
The header pin narrows that to the header the operator meant; beyond it, bind only hosts trusted to
keep the credential.

**Cookies live for one command since #216.** A `Set-Cookie` on one hop is sent on the later hops of
the same redirect chain, as before, and on nothing after it: one command's session no longer rides
another command to the same host. That applies to every command, credentialed or not.

### `invalid_request_options` and stored values

**This is the one refusal an issuer can wedge itself on.** Every other terminal outcome describes
something about the *fetch*, and re-issuing eventually behaves differently. This one is terminal
**and** pre-request: it is decided entirely from the command, so an issuer that re-derives the same
command from stored state is refused identically every cycle, forever, without the origin ever
being contacted. The URL is not slow or broken — it is simply never fetched again, and nothing in
the fact stream distinguishes that from a resource nobody is asking about.

The realistic source is a **stored validator** — an `etag` kept from an earlier fact and replayed in
`If-None-Match` (see
[MUST-8](content-fetch-issuer-contract.md#8-do-not-send-a-validator-until-you-handle-not_modified)).
So take both halves, because they defend different things:

- **Screen the value before it goes on `headers`.** Apply the refusal rules above to a stored
  validator at mint time and send nothing that would be refused — the command then goes out
  unconditional, which costs one full fetch, instead of going out refused, which costs the fetch
  *and* the item's health signal. This is prevention, and it is the cheaper half.
- **Clear the stored value on the refusal, automatically.** On `invalid_request_options`, and on
  that reason alone, discard the stored request options the command was built from. This is the
  backstop for values that were stored under an older screen — including any stored before the
  screen existed — and it is what makes the wedge self-healing rather than operator-driven.

Watcher runs both: `sendable_validator()` refuses to mint an unsendable value, and of the
`fetch_failed` reasons, `clear_validators()` fires on this one alone. An unsendable value that only
a human can clear is an item that stops being fetched until a human notices, which is the failure
mode this refusal is least likely to advertise.

**Replicator no longer supplies this input from its own side (#60).** `etag` and `last_modified`
are screened against the refusal rules *before* they are published, so a validator replayed
verbatim off a `blob_available` passes the **value** rule by construction. The header count and
the byte total remain yours: they are computed across your whole command, and no screening
Replicator does on one value can speak for them. Both halves above still stand: a
consumer can be holding a value published before that fix, and the refusal set is versioned in
Replicator's code rather than on the wire, so a rule that narrows later would refuse a validator
minted under the old one.

**One more condition clears a stored pair, and it is not a refusal.** Watcher also forgets the
validators when bytes *arrive* and fail extraction. The reasoning generalizes to any consumer that
inherits a fingerprint across 304s: a matching validator produces no bytes, so nothing is extracted
and no fingerprint is recomputed — which means a broken extraction would be re-confirmed as a
*successful* check for as long as the origin keeps answering 304. Forgetting the pair forces the
next command to fetch in full and re-assert the failure.

---

## Provenance and trust

`content.fetch` is an **unauthenticated capability**: any writer to the stream can make Replicator
issue an arbitrary outbound HTTP request from Replicator's host and store the response. There is no
signing, no allowlist, and no issuer identity on the frame.

Integrity rests on **bus access control plus a destination guard**, and that control is no longer a
loopback bind.
The broker runs on its own node (`co-broker`, CannObserv/broker#1) and Replicator on another
(`co-replicator`, #88), so what holds the line is **per-service Redis ACL users** — who may `XADD`
to `content.fetch` is a broker grant (CannObserv/broker#2) — and the **Tailscale ACL**, which admits
only the bus participants to the broker at all. **That grant was wider than declared until
2026-09-18** (#90): `replicator` could `XADD` the stream too — its read pattern meeting the `+xadd`
its fact streams need — a gap CannObserv/broker#14 closed with per-service selectors, not a second
issuer. CannObserv/broker#43 closed the mirror image on 2026-10-06: no producer can take delivery
in, or `XACK` out of, its consumer's group. This section named "the moment the bus
spans hosts" as the point where message signing or a URL allowlist becomes the conversation. That
moment passed, the conversation was #89, and it concluded in **neither of those**:

- **No message signing.** Nothing is added to the frame and there is still no issuer identity on
  it. The grant that is too wide is a *broker* grant, and CannObserv/broker#14's per-service
  selectors are where it narrows — the broker already knows which account wrote a frame, which is
  the fact signing would otherwise have to re-establish on the wire. Signing buys something only
  against a writer that *holds* a legitimate grant and is compromised, which is not a threat this
  contract claims today.
- **No URL allowlist.** Declined on the boundaries charter's first and third tests, and declined
  for the issuer's sake: deciding which URLs are fetched is Watcher's job across an open-ended
  corpus, and a list maintained here would be a second copy of that decision with no mechanism to
  stay in sync. The copy that drifts is the one that refuses a legitimate fetch.
- **A destination guard instead** (#95) — the `destination_refused` row of
  [the failure taxonomy](content-fetch-outcome-reference.md#failure-taxonomy-what-happens-and-what-the-issuer-sees). It bounds
  where a fetch may *point* rather than who may issue one, because those are different questions and
  only the second was ever answered by a grant.

**Why the guard, concretely.** The bytes a fetch returns are stored in `co-gcs-blobs` and announced
on `content.blobs`, where every consumer SA can read them — so an unbounded destination made this an
instrument for reading whatever Replicator's network position reaches and republishing it
cluster-wide. On these VMs that is not hypothetical: exeuntu's socket-activated Shelley agent UI
answers `GET http://127.0.0.1:9999/` with **200**, unauthenticated.

**What the guard does not close, stated rather than omitted:** a name that resolves to a public
address at check time and a private one at connect time — DNS rebinding — is still reachable in
principle. The guard resolves and checks every address a name answers with, then hands the name to
the transport, which resolves again. Closing that window means pinning the address through the
connection, which is materially more machinery than the threat justifies while both the tailnet ACL
and the broker's grants bound who can aim a command at a hostile origin.

**`headers` widens that capability, and the widening is bounded here rather than by the broker.**
A bus writer can now attach an arbitrary header — an `Authorization` among them — to a host of its
own choosing. The trust model is the one above — broker grants, not a signed frame — so the guards
in the refusal table above are not a substitute for it; they are the cheap part, taken because it
is cheap. Concretely they stop three things the broker's boundary says nothing about: a `Host`
override that contacts one origin while addressing another, a CRLF in a value that splits the
request into two, and a `timeout_seconds` large enough to park the serial consume path — that last
one a denial of service against every *other* issuer, not against the origin.

Two properties an issuer can rely on: a refused command is refused **before** any request goes out,
and header **values never reach the journal** — only names are logged, so an `Authorization` an
issuer attaches is not re-exposed one layer down.

Relatedly: Watcher is the only issuer, and `seed_fetch.py` requires `--production` for the one
target the live worker consumes. A frame on that stream is fetched for real.

**`content.replicate` does not inherit this section.** A write is bounded by nothing a read is, so
the argument — and an earlier escalation trigger — is made again in
[`content-replicate-issuer-contract.md`](content-replicate-issuer-contract.md) (#34).

---

## Pacing at the deployed defaults

Qualifies the pacing entry under
[what Replicator does not guarantee](content-fetch-issuer-contract.md#what-replicator-does-not-guarantee).

**A wait that fits in one poll window (`REPLICATOR_READ_BLOCK_MS`, 5 s) is slept through
inside the handler**, costing seconds of added turnaround; a longer one stays pending for the
next reclaim, which moves the cadence from seconds to a minute. The wait follows the host's
interval in force, which even at the shipped defaults is not always the 1 s fallback: a host's
published `content.fetch-policy` interval may exceed the window, and a 429 or 503 raises it —
2 s, 4 s, then 8 s from the fallback, so by the third refusal with no 30-minute gap the
interval is past the window and a burst queued for that host parks — as does a `Retry-After`
longer than the window ([POLITENESS.md](../POLITENESS.md#escalation-on-429-and-503)). An
operator can cause it too, by setting `REPLICATOR_MIN_HOST_INTERVAL_SECONDS` above the window.
A refusing host is therefore the one whose commands park, which changes what a reaper should
expect, so it is stated here rather than left to be discovered.

---

## Losing the `command_id` map

Expands [MUST-2](content-fetch-issuer-contract.md#2-persist-command_id--domain-durably-before-publishing).

Losing the map is recoverable but not free: the intent can be re-issued under a fresh
`command_id`, at the cost of another origin request. What is *not* recoverable is the in-flight
fact — it will arrive, match nothing, and have to be discarded.

---

## Version history

Contracts settled in cannobserv#266 (co-core v0.7.0); the failure fact added in cannobserv#270 and
the tz-aware `occurred_at` in cannobserv#273, both shipped in **co-core v0.7.2**; the enriched
`blob_available` metadata in cannobserv#271/#279 and the command's request options in
cannobserv#272, shipped in **v0.7.3** and **v0.7.5**. **v0.8.0** required `info_source_id` on all
three payloads and `command_id` on `blob_available`, re-keyed `blob_available` to
`content_fingerprint:command_id` (cannobserv#300), and added `blob_expires_at` (cannobserv#301).
**v0.40.1** added `render` (cannobserv#602), honoured since #63; a consumer older than that fetches
a `browser` command over HTTP and stores the empty shell, which is why co-core's MUST waited on
Replicator's announcement. **v0.51.1** added `credential_headers` (cannobserv#577), resolved since
#216; a consumer older than that decodes the field and ignores it, sending the fetch without the
credential. **v0.54.2** added `wait` (cannobserv#820), honoured since #285; an older consumer stores at `load`. Replicator requires **co-core ≥ 0.8.0** to decode a command at all.
Founding rationale:
[`docs/plans/2026-06-25-replicator-mvp-design.md`](../plans/2026-06-25-replicator-mvp-design.md).

---

## The envelope, key by key

What `to_wire` puts on the stream; the rule that governs it is
[The frame](content-fetch-issuer-contract.md#the-frame-envelope).

| Key | Value |
|---|---|
| `key` | the envelope's idempotency key, derived by `to_wire` — see the table below |
| `payload` | the model, JSON-serialized — where every field actually lives: the [command](content-fetch-issuer-contract.md#the-command)'s, and the [facts'](content-fetch-outcome-reference.md#the-success-fact) |
| `event_type` | `content_fetch` / `blob_available` / `fetch_failed` — how `from_wire` picks a model |
| `schema_version` | stringified |
| `occurred_at` | ISO 8601 UTC, **tz-aware** — see [the command](content-fetch-issuer-contract.md#the-command) |
| `content_type` | `application/json` |

`key` is derived per payload type, and the three rules differ:

| Payload | Derived `key` |
|---|---|
| `content_fetch` | `command_id` |
| `blob_available` | **`content_fingerprint:command_id`** — per *occurrence*, not per bytes |
| `fetch_failed` | **`command_id:occurred_at`** — deliberately *not* the bare `command_id` |

Neither fact is keyed on a bare identifier: a key naming less than the occurrence collapses
occurrences. `fetch_failed` (cannobserv#270) would drop a multi-failure command's **terminal**
event; `blob_available` (cannobserv#300, the bare `content_fingerprint` through 0.7.7) collapsed two
InfoSources fetching one URL into one fact naming whichever issuer won the race, and left the second
command never closed — which reads as a slow origin, not a bug. **The re-key is a delivery-behaviour
change**: emissions that used to collapse now all deliver. MUST-4 already required idempotence, so
it moves in the safe direction, but the volume differs. Correlation rides on the `command_id`
*field*, never on the key.

---

## What the envelope key is for

`key` is **not** load-bearing on the consume path: Replicator decodes `payload` and dedupes on
`payload.command_id`, never on the envelope key. Its value is operational — it is what makes a DLQ
entry correlatable without parsing JSON (see
[MUST-6](content-fetch-issuer-contract.md#6-handle-fetch_failed-and-keep-a-reaper-anyway)), and it
is what a future partitioned consumer
would shard on.

---
