---
title: Holds set by a 429 or 503 end by themselves, and the pacer honours a stated Retry-After
date: 2026-12-29
status: approved 2026-12-29, the change to the Invintus rule included; holds last at least 1 hour, and the pacer's bound is 1 hour
issue: "#446 (follows #390, #384, #362, #25; epic #154)"
---

# Temporary refusals end by themselves

## Intent

A 429 means "too many requests" and a 503 "overloaded or down". Both are temporary, and either can
say when to come back in `Retry-After`. Two places here don't act on that:

- **Media** holds a host on its first 429 or 503 until an operator removes a file. One stray 503
  from Invintus would stop TVW recordings until someone noticed.
- **The pacer** caps `Retry-After` at 60 s above the host's normal spacing. An origin that asks for
  an hour is asked again after about a minute.

Neither has happened yet: 4,962 logged responses since 2026-09-11 include no 429 or 503. So the
change is kept small.

The brief is issuecomment-8196447188, corrected in issuecomment-8198006454.

### Goals

- A hold set by a 429 or 503 ends by itself, survives a restart, and lengthens on a repeat.
- A bot challenge, a captcha and an Invintus API 403 still wait for an operator.
- A `Retry-After` over 30 minutes is honoured up to a bound, on every path, in both header forms.

### Non-goals

- Fetch and capture setting holds. #390 settled that they don't.
- Re-issuing a refused command. That stays the issuer's.
- Remembering the pacer's state across a restart.

## The rule this relaxes

The operator's Invintus rules (archiver#410, 2026-12-17) say: stop at the first 429, 503 or API 403,
and *the host stays held until the operator clears it*. This keeps the first half. It changes the
second for 429 and 503 only: **the host is held for a set time, then asked again.** The operator
approved this on 2026-12-29.

## Decisions

### 1. Which holds end by themselves

| What the origin said | Today | Proposed |
|---|---|---|
| Invintus: 429 or 503 | until an operator | **timed** |
| Invintus API: 403 | until an operator | unchanged |
| YouTube: `http error 429`, `rate-limited by youtube` | until an operator | **timed** |
| YouTube: `not a bot`, `captcha challenge` | until an operator | unchanged |
| YouTube: 503 | retried, no hold | unchanged |

If yt-dlp prints both kinds of YouTube marker, the operator's wins: `_CHALLENGE_MARKERS`
is searched before `_RATE_LIMIT_MARKERS`, and a test pins the order.

### 2. How long

**The longest of three, and never over 24 hours:**

- 1 hour;
- the origin's `Retry-After`, when it sent one (yt-dlp never passes it on);
- on a repeat, twice the last hold.

So refusals in a row hold for 1, 2, 4, 8, 16, then 24 hours.

**This differs from the brief,** which would hold for exactly `Retry-After`; the operator chose the
1-hour minimum. An origin that always
sends `Retry-After: 5` would then be asked every few seconds, by a rule meant to stop. The pacer
already treats the header the same way: it can lengthen a wait, never shorten one.

**A repeat** is a refusal within 24 hours of the last hold's end. Later than that, it starts again at
1 hour. A success doesn't reset it, so no successful request has to write anything.

These are module constants, not settings, like the pacer's.

### 3. The hold file

One new field, `expires_at`. The file stays on disk after it expires, because it's what makes the
next refusal a repeat.

- **No `expires_at`, or one that can't be read as a time with a zone, means until an operator
  removes it.** So every old, hand-written or damaged file keeps its meaning.
- **A timed hold never replaces an operator's.** If a 429 lands after a bot challenge or an API 403,
  the operator's hold stands. The other way round, the operator's hold replaces the timed one.
- **A refusal while a timed hold is still running isn't a repeat.** Two commands can be refused
  together. The later end time wins, and nothing doubles.
- **`rm` still clears a hold at once,** and also forgets the count.

A file in the directory therefore no longer proves that a host is held; `expires_at` does.

### 4. What the command and the journal say

The command closes `origin_refused`, as today, so the wire doesn't change. `detail` gives the end
time and comes before yt-dlp's text, because a fact's `detail` is cut at 500 characters:

> `m-download.invintus.com is held until 2027-01-04T18:00:00Z (HTTP 503); ask again after that`

A timed hold is logged at WARNING, `held a media host for a set time`, with `expires_at`. The
operator's hold stays at ERROR with today's text. Fetch's and capture's refusal line gains
`held_until`.

### 5. The pacer keeps a stated time

`_HostState` gains `not_before`. A 429 or 503 with a `Retry-After` sets it to that time, **at most 1
hour away**, and `wait_seconds` returns whichever is longer: the usual spacing or the time left.

- **The guessed escalation is unchanged:** its 60 s cap, its 30-minute window, and the header's
  effect on it. No host is asked sooner than today.
- `record` and `_prune` keep `not_before` while it's in the future.
- A second refusal can move the time later, never earlier.
- The journal line for a refusal gains `wait_seconds`, the wait now in force.

**Why 1 hour.** A waiting fetch stays pending with no fact, and counts in `scripts/inflight.py`,
which must print 0 before a patch step. One hour is already the cap on
`REPLICATOR_MIN_HOST_INTERVAL_SECONDS`, for the same reason. An origin that asks for longer gets one
request an hour. A hold can run to 24 hours because a held command closes instead of waiting.

### 6. Media reads what fetch reads

`_retry_after_seconds` and `_RATE_LIMIT_STATUSES` move from `handler.py` to `pacing.py`, made public,
and media uses both. The parser also stops raising on a date too long for a C int, which it did
before. So media reads an HTTP-date, and outside Invintus a 503 slows the host as a 429
does. A wait too long for media's in-handler limit (300 s) leaves the command pending. It then comes
back at the media reclaim, 4 h 10 m later.

## Contract change

No field, token or MUST changes. What changes is what `origin_refused` means: the hold may end by
itself, and `detail` says when.

| Document (tokens of 10,000) | Edit |
|---|---|
| `content-media-issuer-contract.md` (9,980) | **Trimmed first.** Politeness, and the `origin_refused` row |
| `POLITENESS.md` (9,521) | "Escalation" and "Held hosts", trimmed as they're rewritten |
| `content-fetch-outcome-reference.md` (9,873) | The held row and the `origin_refused` note |
| `content-capture-issuer-contract.md`, `content-fetch-issuer-reference.md` | The held row; the `Retry-After` sentence |
| `ARCHITECTURE.md`, `errors.py` | "An operator clears" becomes "an operator, or time" |

`AGENTS.md` needs no edit.

**Notices,** drafted at ship time and posted only on the operator's word: archiver#662, the CLI, and
Watcher. The fetch contract requires one when its guidance changes. Archiver's has one point to act
on: **it sends its next queued recording as soon as one fails, so a queue drains into failures while
a host is held.** That's true today too.

## Known limits

- **A restart forgets the pacer's stated time.** The next request asks again and learns it again.
  Holds are files, so they survive.
- **After a long stated wait, a host returns to its normal spacing,** because the 30-minute window
  has passed. The next refusal slows it again.
- **A `Retry-After` over the bound isn't honoured in full:** over 1 hour on the pacer, over 24 hours
  on a hold.
- **A host that refuses every request still keeps the patching gate shut,** as today. The bound
  limits one wait, not how many there are.
- **Watcher re-issues a fetch before a long wait ends.** Its reaper times out at 1,800 s and gives up
  after 3 re-issues. During a 1-hour wait it sends up to two more commands for the same URL. All of
  them run when the wait ends, spaced by the pacer. A host that refuses for over 30 minutes already
  has this effect today. Raising `WATCHER_FETCH_COMMAND_TIMEOUT_SECONDS` above an hour avoids it,
  and the notice says so.
- **Expiry uses the wall clock.** A clock step moves the end of a hold.

## Testing

Test-first. Origins are mocks; nothing is sent to Invintus or YouTube.

- **`HoldBook`:** expiry on a moved clock; a new book on the same directory (a restart); the
  doubling, its 24-hour cap and its reset; a refusal during a live hold; an operator's hold kept
  over a timed one, and replacing one; missing, damaged and zoneless `expires_at`.
- **Media:** each row of the table in decision 1; both header forms; the end time in `detail`, with
  long yt-dlp text; a 503 outside Invintus.
- **Fetch, browser fetch, capture:** let through once a timed hold ends, in the same process.
- **Pacer:** a 45-minute `Retry-After` still waited out after 31 minutes; the 1-hour bound; `record`
  and `_prune` keeping it; a second, shorter header.

## Deploy and rollback

One PR, one deploy, code only. The live check is a clean boot and ordinary fetches completing. Don't
deploy during a patch run; the next patch day is Friday 2027-01-01, from 14:00Z.

**A rollback needs one step:** older code ignores `expires_at`, so it treats every hold file as an
operator's. Remove any expired file from `/var/lib/replicator/media-holds/` first. The directory
doesn't exist today, because nothing has ever been held.
