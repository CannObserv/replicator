# Per-host politeness

How Replicator spaces its requests to one origin: how a wait is spent, where the
numbers come from, and when a host's spacing escalates. The boundary underneath —
Replicator enforces, the issuer decides, the decision travels over the bus — and
what the policy stream's producer owes are the charter's
([replicator-boundaries.md](contracts/replicator-boundaries.md#worked-example--per-host-politeness));
this file is the consumer-side mechanism.

**All of it assumes one worker process (#390).** The pacer's state is held in memory, the
holds are files on this host, and the Invintus slot is a semaphore in the process. A second
worker would double the rate an origin sees. Running one is a design change, not a setting:
[the charter](contracts/replicator-boundaries.md#test-2-assumes-one-worker-390-2026-12-20).

## Spending a wait

- **Politeness is enforced here and decided elsewhere, and since #19 the numbers actually arrive.** `src/worker/pacing.py` holds a host → last-request map in memory (derived, bounded, rebuildable — one of the three state shapes the boundaries charter permits) and reports a wait; `handler.py::pace` spends it. **Two ways to spend it, split by duration, because neither works alone on a serial consume path** ([why](#why-the-wait-splits-by-duration)): a wait ≤ `REPLICATOR_READ_BLOCK_MS` is slept through, a longer one raises `TransientFetchError` and parks the command for `claim_stale`. The pacer is built from settings when not injected — the seam fails **open**, and a byte path that quietly stopped pacing is indistinguishable from one that is working. Only a request that actually goes out calls `record()`: stamping a parked attempt would space the origin from requests it never received. **Keyed on the host asked for, not the host reached** — httpx follows redirects inside the driver, so URLs funnelling into one portal hit it at N× the intended rate; recorded as a known limitation in the charter rather than fixed here, because the fix breaks "one request, one record" — **#19 did not resolve it**, it only made the fix more defensible. Signal: `paced_seconds` on the byte path's success line (per-fetch, correlate with `duration_ms`), `tracked_hosts` on `pace`'s own INFO line, which fires only when a wait was actually spent. The pacer resolves each host's interval through the `policy` seam — a bare callable, not the map, so `handler.py` stays ignorant of `content.fetch-policy` the way `loop.py` stays ignorant of `content.blobs` (#12, #19, watcher#245, cannobserv#285). **Adaptive upward since #25**: a 429 or 503 raises that host's interval above the published floor until a quiet window passes ([below](#escalation-on-429-and-503)). **One pacer, two callers since #138**: `main.run` builds it once and injects it into the fetch handler and the capture handler, whose loops run concurrently, so `pace` re-reads the wait after each sleep and records only once it reads zero — whoever wakes second waits another interval — and parks once the *total* would pass the sleep bound, so the stop budget's pacing term still holds.

### Why the wait splits by duration

**Enforcement mechanism:** when a host's bucket is dry, leave the message in the PEL and let
the reclaim bring it back. That is already the idiom for the disk ceiling — a policy check in
the handler, not new machinery — and it inherits the ceiling's safety property: the raise is a
`TransientFetchError`, which is exempt from the delivery ceiling, so a paced command cannot
DLQ for being paced.

**It also inherits the ceiling's granularity, and parking alone is therefore not a sufficient
mechanism.** A parked message returns via `claim_stale`, so the finest per-host spacing it can
express is `REPLICATOR_CLAIM_MIN_IDLE_MS` — **60 s by default**. Watcher's baseline was
`DEFAULT_MIN_INTERVAL = 1.0` s (`watcher/src/core/rate_limiter.py`, deleted with the cutover),
backing off to `BACKOFF_MAX_INTERVAL = 60.0` s. So parking alone matches the *backoff* case and
misses the *normal* one by 60×, silently and in the safe direction, which makes it easy to ship.

The constraint, stated so a design has to answer it: **a serial consume path cannot both sleep
for a short wait and stay available to other hosts.** Sleeping in the handler blocks every
other command in the group — which is why parking exists — and parking cannot express a
sub-reclaim interval.

**Resolved by splitting the wait by duration**, and shipped with what the [charter](contracts/replicator-boundaries.md) now records as the fallback default (then the interim one):
a wait no longer than one poll window (`REPLICATOR_READ_BLOCK_MS`) is slept through in the
handler, and anything longer parks. The bound is derived from an existing setting rather than
given its own, because it is the same quantity — a wait shorter than a poll the loop already
performs adds nothing to the shutdown latency `TimeoutStopSec` is sized for. The stop event
cuts the sleep short, and an interrupted wait is not an elapsed one: the command parks rather
than fetching unpaced on the way out. `src/worker/pacing.py`, `handler.py::pace`.

## The policy stream

- **`content.fetch-policy` is the third stream kind, and it is read groupless.** `src/worker/policy.py` replays it from `0-0` at boot and tails it thereafter; `FetchPolicyMap` is the state, `run_policy_reader` the poll loop, a peer of the consume loop and the retention sweep in `_run_until_first_exit`. Hyphen, not a third dot segment — `content.fetch.policy` collides with the `<topic>.dlq` derivation of the command stream, so use `streams.CONTENT_FETCH_POLICY`. **No consumer group**: every worker needs every message, and a group here grows a PEL nothing drains — hence no `ack` and no DLQ either, and a frame that will never decode is skipped by forcing the cursor (`seek`). **The tail reads `count=1`; the boot replay reads `REPLAY_COUNT` (#85).** `AsyncBusTailReader` advances its cursor only on a fully-decoded batch, so recovering from a poison frame at `count>1` means draining the well-formed prefix at `count=1` *before* seeking past it (`seek` only moves forward). The tail deletes that ordering rather than implementing it, and it costs nothing — the stream gains three entries every five minutes and the read blocks. The replay cannot: its round trips are the *length* of the stream, not the rate of the producer, and the charter's `MAXLEN` ask is the producer's to honour. Untrimmed at 29,770 entries the live stream took 950 seconds to replay one entry at a time — a sixteen-minute boot in which `ensure_group` had run but neither consume loop had reached a first read, which from the broker is one non-blocking `xread` connection and no blocked `xreadgroup` at all. So the replay batches and pays for the sequence: on a `BusMessageAnomaly` it degrades to `count=1`, drains the prefix, seeks past the poison, and restores the batch on the first read that succeeds **after** the seek. Both halves of that condition rule out one of the two simpler rules (#85 CR 7): restoring on the *skip* spends a whole batch rediscovering the next frame of a run of malformed ones, and restoring on any *success* re-raises on the same poison once per entry of the prefix still ahead of it — `2P + 2` reads rather than `P + 4`. **`AsyncBusTailReader.replay()` is unusable and `PolicyReader` deliberately omits it** (#19 CR #1) — why, under [Applying a policy](#applying-a-policy). Recovery is bounded (`MAX_POISON_SKIPS`, shared with `loop.py`) and interruptible — why, under [Applying a policy](#applying-a-policy). **Replay runs synchronously before the consume loop starts**, or the worker's opening commands are paced against an empty map; a failed replay is absorbed rather than fatal, because the cursor advanced only over what decoded and the tail drains the rest. It brackets itself in the journal — `replaying the fetch policy stream` before, `fetch policy replay complete` after — and **`worker ready` is logged after it**, so the line that names both groups and both consumer names cannot precede the loops by a replay's length (#85). **Applying a policy logs only when the value changes**, live or tombstoned: a cron republish of an unchanged set is the common case and an ungated line made the journal a function of the stream's length rather than of what happened. `tracked_hosts` on the summary line is the gauge that the map is populated; `applied a host fetch policy` is the event that one moved. The four ways to apply a message wrongly and silently, and the two frame hazards, are under [Applying a policy](#applying-a-policy). The reader **absorbs its own failures** like `run_sweeper` does: politeness is not load-bearing for correctness, and a broker that is genuinely gone surfaces through the consume loop, which has the delivery obligations. Its blocking read uses `REPLICATOR_READ_BLOCK_MS`, the same window the consume loop uses and concurrently with it, so `TimeoutStopSec` gains no term (#19, cannobserv#285 — v0.7.7).

### Applying a policy

Four consumer-side rules that came out of building it, each one a way to be wrong silently:

- **`revoked` means "no explicit policy", not "no limit".** It is the tombstone LWW has no
  delete for, and the host falls back to the same conservative default an unknown host gets.
  `min_interval_seconds` is `None` on a tombstone by design, so **branch on `revoked` first** —
  a consumer that reaches for the interval stores a `None` and hands it on as a number.
- **`0.0` is a legal interval** meaning "this host needs no spacing", and it is falsy.
  `policy.get(host) or default` turns an explicit operator decision into a missing one.
- **The default's strictness cannot be asserted at startup.** A published interval has no upper
  bound, so there is no value to validate against short of importing the issuer's own backoff
  ceiling — the constant a bus-delivered policy exists to keep out of this service. What is enforceable is the
  moment a real policy turns out to be *stricter* than the fallback that would replace it on
  revocation or staleness, which is logged per host at apply time and is the number an operator
  raises.
- **Arrival order is not publication order.** The producer republishes its whole set
  periodically; a republish assembled from a snapshot taken before a change that already
  shipped would revert it, silently and in the loosening direction. Since F1 the producer is
  Archiver, whose outbox can also publish a retried row behind the next one. The map holds the
  last applied **frame** per host, tombstones included, and orders the next one through
  co-core's `fetch_policy_supersedes` (#136): a higher `generation` applies, and `occurred_at`
  is never consulted. An equal one is a republish repeating its delta, so it is skipped, with
  no log line. **Every frame carries one** since co-core 0.53 (cannobserv#629, #238): a frame
  without, the key missing or `null`, fails to decode and is skipped as poison, never applied.

  The tombstone keeps its frame. A map that forgot it would let the stale live frame it
  superseded resurrect the host.

And two that are about the frame rather than the policy:

- **`from_wire`'s dispatch table is global**, so a `blob_available` XADDed here decodes *cleanly*
  into the wrong model rather than raising. There is no anomaly to recover from, no group, and
  nothing to dead-letter — the only defence is an `isinstance` check before destructuring,
  exactly as the command path does.
- **`AsyncBusTailReader.replay()` cannot be used to do the replay.** It accumulates across many
  `read` calls and returns its list only on a clean finish, so any raise part-way through
  discards everything it read while the cursor has already advanced — a poison frame at position
  *k* silently loses the *k−1* policies ahead of it, permanently, and on a last-write-wins stream
  a lost policy is indistinguishable from one never published. Drive `read` and apply each batch
  as it arrives. Recorded here and not only in the code because the next consumer of this stream —
  or of any future config/state stream — will reach for the method whose name says what they
  want. Worth fixing upstream (cannobserv#285) so the driver's own docstring carries it.

Recovery from a frame that will never decode is **bounded and interruptible**: an anomaly is
evidence the broker is answering, so it must not count toward the outage backoff — which leaves
a run of them with nothing slowing it down, hence a `MAX_POISON_SKIPS` bound past which the boot
replay gives up (the tail resumes from the same cursor) and the tail parks. The replay also
rides the worker's stop event, because how long it runs is the producer's business: the
charter asks the producer to `MAXLEN`, and Replicator cannot enforce it.

### Inspecting the stream

`rcli` is the function sourced under
[COMMANDS.md → Inspecting the consume path](COMMANDS.md#inspecting-the-consume-path).

Where to start when a host is being fetched more or less often than expected. The stream is
config/state: last-write-wins per host, read **without a consumer group**, replayed from the
beginning at every worker boot.

```bash
# Has the producer published anything at all? An empty stream is not an error —
# it means every host resolves to REPLICATOR_MIN_HOST_INTERVAL_SECONDS — but it
# is the first thing to rule out, and it looks identical to a working consumer.
rcli XLEN content.fetch-policy
rcli XRANGE content.fetch-policy - + COUNT 10

# What one host is actually paced at. `revoked: true` is a tombstone meaning
# "no explicit policy", not "no limit" — it falls back to the env default.
# An Invintus host is never paced below 1 s, whatever this says (#390).
rcli XRANGE content.fetch-policy - + COUNT 500 | grep '"host":"example.test"'

# Expected EMPTY. A group here is a bug: every worker needs every message, so a
# group would compete for them and grow a PEL nothing acks or drains. Denied to
# the `replicator` user (#85) — ask the broker operator, or infer it the way
# tests/worker/test_policy_integration.py does, from the absence of a PEL.
rcli XINFO GROUPS content.fetch-policy   # NOPERM as replicator
```

The worker's own view, from the journal — what it rebuilt at boot and what it has applied since:

```bash
sudo journalctl -u replicator | grep 'replaying the fetch policy stream'  # the boot replay started
sudo journalctl -u replicator | grep 'fetch policy replay complete'   # tracked_hosts, messages, hosts_stricter_than_default, duration_ms
sudo journalctl -u replicator -f | grep 'applied a host fetch policy' # host, min_interval, and the default beside it
sudo journalctl -u replicator | grep 'stricter than the fallback'     # raise REPLICATOR_MIN_HOST_INTERVAL_SECONDS
```

`tracked_hosts: 0` with a non-empty `XLEN` means messages arrived and none applied — check for
`ignoring a ...` warnings on the same boot. The last grep is the one that needs acting on: it
names a host whose real policy is stricter than the fallback that would replace it if the
policy were revoked or missed on a replay.

`applied a host fetch policy` and `stricter than the fallback` fire on a *change*, not on every apply — so an empty grep is not "resolved";
read `hosts_stricter_than_default` on the replay summary instead. Why:
[below](#reading-the-apply-log).

To confirm the map is populated rather than to watch it move, read `tracked_hosts` on the same
line with `XLEN` beside it; `worker ready` follows the replay, so seeing it means the consume
loops are about to make their first read.

### Reading the apply log

Of the journal greps for this stream [above](#inspecting-the-stream):

**The last two greps are silent while nothing changes, by design (#85).** `applied a host fetch
policy` and the `stricter than the fallback` warning beneath it both fire on a *change*, not on
an apply: the producer republishes its whole set on a cron, so ungated they meant unchanging
entries every five minutes forever and one per historical entry during the boot replay — 29,770
of them, at ~31 lines/second, the day #85 was filed.

That gating is right for an event and wrong for a **standing condition**, which is what "this
host's policy is stricter than your fallback" is — it holds until an operator raises
`REPLICATOR_MIN_HOST_INTERVAL_SECONDS` or the producer lowers the policy. So do not read an
empty `stricter than the fallback` grep as "resolved": on a stream nobody has touched for a day
the last warning has rotated out while the condition still holds. Read
**`hosts_stricter_than_default`** on the replay summary instead — every boot re-asserts it, and
non-zero is what says to run the warning grep unwindowed (no `--since`) to find out which hosts.

**One `ignoring a fetch policy` line names an ordering refusal (#136), and an equal-generation
skip names none** — that skip is every Archiver republish. `older than the one already applied`
carries `generation` and `held_generation`: an outbox reorder. **A frame without a `generation`
logs `skipping a malformed frame on the fetch policy stream`** (WARNING, #238), with
`invalid_fields` naming the failure, `generation: missing` or `generation: int_type` for `null`.
That field appears on any frame that failed validation; the frame's values never do.

## Escalation on 429 and 503

- **A 429 or a 503 escalates that host's spacing, and only those two (#25).** The
  adaptive politeness Watcher ran on its own fetch path and lost at the Phase 4
  cutover, re-homed here on the charter's second test: an origin's tolerance
  across commands is visible to nobody but the fetcher. `handler.py` reports the
  status to `HostPacer.report_rate_limited`, which multiplies the interval in
  force by `BACKOFF_MULTIPLIER` (×2, first step ≥ 2 s) up to
  `BACKOFF_MAX_HEADROOM` (60 s) **above that host's floor**, and drops it in one
  step once `BACKOFF_DECAY_SECONDS` (1800 s) pass without another refusal. Media
  reports both statuses too, for any host it doesn't hold. Seven
  rules an agent has to keep:
  - **The published number stays the floor.** Escalation may only ever raise the
    effective interval above it. The floor is re-resolved on every read rather
    than folded into the escalation, so a republished policy — or a revocation —
    takes effect on the next command. A host that once 429'd can never come back
    less polite.
  - **The ceiling is headroom above that floor, not an absolute interval** (CR #14).
    Watcher's was absolute (`BACKOFF_MAX_INTERVAL`), over one global floor of 1 s.
    With per-host published numbers (#19), an absolute ceiling would be silently
    inert for every host whose policy already exceeds it: the origins already
    marked fragile, and so the likeliest to go on refusing.
  - **Narrower than transient.** Keyed on the *status*, not on the exception type:
    a 500 or a 504 is a `TransientFetchError` too, but it is an origin bug or a
    slow upstream rather than a statement about request rate, and slowing a host
    for a fault more requests would not have caused buys nothing.
  - **The quiet window is measured from the last refusal, not the last request.**
    (Watcher's `Domain.last_request_at` reads like the latter, but was written only
    on a 429.) A host fetched every minute never has a half-hour gap between requests,
    so a window measured from traffic would hold its escalation forever.
  - **`Retry-After` raises an escalation, never softens one.** Read on both
    statuses and every path, in both wire forms (delta-seconds *and* HTTP-date, RFC 9110
    §10.2.3; `pacing.py::parse_retry_after`), clamped to the same headroom as any other
    escalation. A malformed, absent, or already-past value falls back to the multiplier:
    `delay-seconds` is `1*DIGIT` and is checked as such, not left to
    `int()`, which also accepts `1_0` as ten. Applied
    as `max(multiplier step, header)`, because an origin refusing while asking for
    a one-second delay is describing the cadence it is already refusing.
  - **A stated time is also kept as a time (#446),** apart from the guess: nothing goes to the
    host before it, for up to `MAX_STATED_WAIT_SECONDS` (1 h). Neither the headroom nor the quiet
    window shortens it, and a later refusal only moves it back. The hour is because a parked
    command publishes nothing and, on fetch, keeps `scripts/inflight.py` above 0, which blocks a
    patch step. An origin asking for longer gets one request an hour. The refusal line's
    `wait_seconds` is the wait now in force. A restart forgets it, as it does the escalation.
  - **No fact, no setting, no second map.** The escalated interval is transient
    mechanism state: nothing publishes it (a 429 is non-terminal and emits no
    fact at all), the constants are module constants rather than `REPLICATOR_*`
    settings — the numbers an issuer owns travel on `content.fetch-policy` and
    these are not those — and the state shares `HostPacer`'s existing bounded map
    so `MAX_TRACKED_HOSTS` still governs it. `_prune` keeps an entry whose window
    is open even once its interval has elapsed: reclaiming it would honour a
    memory bound by becoming less polite.

## Held hosts (#362, #390)

**A held host gets no request, on any path.** Media sets a hold when an origin refuses it; it ends
[by itself or when an operator clears it](#how-a-hold-ends-446). Fetch, browser fetch and capture
read holds and never set one: a 429 or 503 there [escalates](#escalation-on-429-and-503) and
retries. All read one `HoldBook` (`src/worker/holds.py`), whether media is on or off.

- **On fetch and capture**, `handler.py::pace` checks before any wait, and again after the last one.
  A refused command closes `origin_refused`: fact, dedupe key, ack, **no DLQ entry**, and one
  WARNING, `refused a command for a held host; nothing was sent`, with `held_until` (empty when
  an operator has to clear it) and the file.
- **A hold that can't be read is not "no hold".** Only a missing file is, or one whose end has
  passed; any other read error parks the command (transient) and sends nothing.

What the check misses, all accepted in #390:

- on fetch and capture, a redirect that lands on a held host: like pacing, it's keyed on the host
  asked for. Media checks each hop;
- on browser fetch and capture, a page's subresources, such as an embedded YouTube or Invintus
  player;
- YouTube's other names: `youtube.com`, `m.youtube.com`, `youtu.be` and `www.` forms share the key
  `www.youtube.com`; `music.youtube.com`, `youtube-nocookie.com` and `i.ytimg.com` don't;
- a host spelled unusually, which a client may still resolve to the held one: percent-encoded, or
  with non-ASCII dots;
- a hold file made by hand under any other name than the key: `youtu.be` is never read;
- a YouTube bot challenge met by a page fetch, which nothing recognises.

### How media sets one

Media paces each HTTP request with fetch's `HostPacer` (yt-dlp's are its own), one at a time per
host across its loops (#370), so an origin's tolerance is one number however it is asked. **Invintus**
(`invintus.com` and its subdomains) has a floor of one request a second per host, whatever its policy
or the fallback says. The pacer holds it (`HostPacer._floor_for`), so it binds every path (#390).

**On media, its first 429 or 503, or the API's first 403, holds the host.** That command's outputs
fail `origin_refused`. The hold is a file, `REPLICATOR_MEDIA_HOLDS_DIR/<host>` (default
`/var/lib/replicator/media-holds/`), holding the URL, the status, the times and the command that
clears it. It survives a restart, and nothing in the worker removes it.

**YouTube is held too (#384), on what yt-dlp prints.** A run whose stderr names a bot challenge
(`not a bot`, either apostrophe), `captcha challenge`, `rate-limited by YouTube` or `HTTP Error
429` holds `www.youtube.com`, the one host every YouTube form is rewritten to before yt-dlp runs.
googlevideo is reached only inside a run the hold has already stopped. The hold is checked before
each yt-dlp run; a kept whole file needs no run, so it is still reused. The file's `status` is
`429` for a 429 and `0` otherwise, and its `detail` names the marker and the URL. The marker is
`not a bot` because the age prompt shares the `Sign in to confirm` prefix: an age-gated, removed or
403'd video fails `extractor_failed` and holds nothing. A yt-dlp run already in
flight when another command sets the hold runs to its end.

Why a hold and not fetch's escalation: Invintus serves every TVW recording, so a refusal is about
all of them, and a backoff would retry a 4-hour backlog into an origin that has already said no.
Other hosts keep [fetch's rules](#escalation-on-429-and-503).

### How a hold ends (#446)

| Set by | Ends |
|---|---|
| An Invintus 429 or 503; YouTube's `HTTP Error 429` or `rate-limited by YouTube` | **By itself,** at the file's `expires_at` |
| An Invintus API 403; YouTube's `not a bot` or `captcha challenge` | **When an operator removes the file,** after reading why: `rm /var/lib/replicator/media-holds/<host>` |

- **A timed hold is the longest of** 1 hour, the origin's `Retry-After` (yt-dlp passes none on) and,
  if the host refuses again within 24 hours of the last hold's end, twice that hold. Never over 24
  hours. The operator's numbers (2026-12-29), so constants in `holds.py`.
- **A file no longer proves a hold.** An ended one stays, so the next refusal is known as a repeat:
  read `expires_at`. Empty, missing, or not a time with a zone means an operator clears it.
- **An operator's hold wins:** a timed one never replaces it, and a challenge printed beside a rate
  limit is what counts.
- **A second refusal during a live timed hold isn't a repeat:** the later end stands.
- `rm` ends either kind at once, and forgets the count. No restart is needed: every request reads
  the directory.
- **In the journal,** a timed hold is a WARNING, `held a media host for a set time`; an operator's
  is an ERROR, `held a media host until an operator clears it`.
- **Before rolling back past #446,** remove ended files: an older worker ignores `expires_at` and
  reads every file as an operator's hold.

## Variables

- `REPLICATOR_MIN_HOST_INTERVAL_SECONDS` — minimum spacing for a host with **no explicit policy**; default `1.0`. Since #19 this is the *fallback*, not the rule: the per-host numbers arrive on `content.fetch-policy` and an unknown, revoked, or not-yet-replayed host resolves here — never to unlimited, because a boot replay cannot tell a consumer whether the set it received is whole. 1.0 is copied from Watcher's `DEFAULT_MIN_INTERVAL`, chosen because it invents nothing. A wait ≤ `REPLICATOR_READ_BLOCK_MS` is slept through in the handler; a longer one raises `TransientFetchError` and parks the command, so the effective floor on a *parked* wait is `REPLICATOR_CLAIM_MIN_IDLE_MS`. **`0` no longer disables pacing outright** (#19 narrowed it): it is the fallback for unpublished hosts only, and a host with a policy is still paced by it — letting an env var veto a published value would invert the ownership split the charter settles. Capped at `3600`: past an hour the command parks and re-parks without ever dead-lettering (transient failures are exempt from the delivery ceiling) while the issuer's reaper concludes loss, so a fat-fingered extra zero should fail at startup rather than read as healthy. **It cannot be validated against what a producer might publish** — a published interval has no upper bound — so the strictness contract is enforced the only place it is knowable: a WARNING per host at apply time when a real policy turns out stricter than this number
