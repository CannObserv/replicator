---
title: Fetch, browser fetch and capture refuse a held host; the Invintus floor binds every path
date: 2026-12-28
status: approved 2026-12-28, with fetch and capture reading holds but never setting one
issue: "#390 (follows #362, #384; epic #154)"
---

# One politeness for a held host

## Intent

Media stops asking an origin that has refused it: it writes a *hold*, a file only an operator
removes. Fetch, browser fetch and capture don't read holds, so they would go on asking. Media also
keeps Invintus to one request a second, and a published fetch policy can undercut that on the other
paths.

The brief is the pre-flight (issuecomment-8138973142) and the build brief (issuecomment-8139304605),
with the corrections in issuecomment-8139853970.

### Goals

- A fetch, a browser fetch or a capture for a held host closes `origin_refused`, and no request is
  sent, whether media is on or off.
- Removing the hold file lets the next command through, with no restart.
- One YouTube hold covers all four of its host names.
- No published policy, and no fallback setting, takes an Invintus host below 1 s between requests.

### Non-goals

- The single politeness interface and a shared store. Both stay on #390's list for a second worker.
- Pacing yt-dlp's own requests.
- Any change to when media sets a hold, or to how a refused media command closes. Whether a 429
  should hold until an operator acts is a separate issue.

## Decisions

### 1. The check is in `pace()`, twice

`handler.pace()` is the one function all three paths call before a request. It checks the hold:

- **before any wait**, so a held host is refused at once rather than parked by an escalated interval;
- **again after the last wait**, with no `await` between that check and `record()`. Another command
  may have held the host in the meantime. `MediaFetcher._pace` already does this.

A refused command is never stamped on the pacer, since nothing was sent.

`pace()` runs after the disk ceiling and after the check for a missing browser. A command stopped by
either stays parked as it does today, and is refused once it gets past them. It sends nothing in the
meantime.

### 2. The outcome: a terminal fact, an ack, and no dead-letter entry

**Question from the brief: does a refused command go to the DLQ? No.** The operator has one thing to
act on, the hold, and it's already logged at ERROR and sitting on disk. A copy of every refused
command would bury the entries that do need attention.

- `pace()` raises the existing `CompletedWithoutBlobError`, the type a 304 uses. The loop publishes
  the fact, writes the dedupe key, then acks. No new exception type and no change to the loop.
- `origin_refused` joins `FailureReason` and `CaptureReason`. It's media's token, because the event
  and the remedy are the same.
- **The dedupe key is wanted here too.** Without it, a crash between the fact and the ack could end
  with `blob_available` for a command already announced as closed, if the hold was cleared in
  between. The cost: the same `command_id` can't be replayed for 24 h. MUST-1 already asks for a
  fresh one.
- **Media is unchanged.** Its refused commands still dead-letter. They are few, and each one is a
  recording somebody may want to replay by hand.

**`status_code` is always empty on this close,** because nothing was sent. Watcher records the
field as the origin's answer.

### 3. The refusal gets its own log line

**Question from the brief: is one log line enough? Yes, one per refused command**, at WARNING, since
no dead-letter entry records it. It carries `command_id`, `url`, `host`, `held_since`, the hold's
status and the file to remove.

Both failure reporters also say "the dead-letter still happens" when publishing a fact fails. That
is false for this close, so the line is corrected for `origin_refused`.

### 4. A new module, `src/worker/holds.py`

`Hold` and `HoldBook` move there from `media_fetch.py`, with `is_invintus` and the YouTube host
names, so the fetch path never imports the media fetcher. `main.py` builds one book beside the
shared pacer, always, and `Shared` carries it to fetch, capture and media.

`HoldBook` changes in three ways, because every fetch will now depend on it:

| Case | Today | After |
|---|---|---|
| `youtube.com`, `m.youtube.com`, `youtu.be`, with or without `www.` | only `www.youtube.com` is held | all share the key `www.youtube.com` |
| A trailing dot (`www.youtube.com.`) | not held | same key as without the dot |
| A hold file that isn't UTF-8 | not held | held, as an empty or hand-edited one is |

**A hold that can't be read parks the command.** Only "no such file" means "not held". Any other
read error, such as a directory the worker can't open, becomes a `TransientFetchError`: nothing is
sent, nothing is lost, and the commands resume once the permission is fixed. Unhandled, that error
would dead-letter every fetch after about 4 minutes.

`REPLICATOR_MEDIA_HOLDS_DIR` keeps its name and default. Renaming it would touch production's env
file for no gain.

### 5. The Invintus floor moves into the pacer

`HostPacer._floor_for` returns at least 1 s for `invintus.com` and its subdomains, whatever the
policy or the fallback says. A slower policy still applies, and escalation still climbs from there.

`MediaFetcher`'s private Invintus clock is then redundant, and is removed. One constant and one
clock serve every path. The one-download-at-a-time slot stays in `MediaFetcher`.

### 6. Fetch and capture never set a hold

The brief asked whether a 429 from an Invintus host on a fetch should write the hold, as media's
does, and recommended yes. **Operator's decision, 2026-12-28: no.**

- A 429 means "too many requests" and a 503 "overloaded or down". Both are temporary. Neither says
  access is prohibited.
- Nothing recorded says either origin uses them to mean that. This worker's journal for 17 to 28
  December has 43 Invintus responses, all 200 or 206. Observo's burst test of 15 concurrent requests
  drew only 200s and no `Retry-After`. YouTube's two refusals of this host were bot challenges.

So both statuses keep today's behaviour on fetch and capture: the pacer escalates and the command
retries. Only media sets holds.

## Contract change

One new token on two streams. It's additive: `reason` is a plain string, and both consumers branch
on `terminal` first [read, 2026-12-28].

- **Watcher** marks the item failing with the reason, and its next scheduled check heals it once the
  hold is gone. No code change.
- **Archiver** records the failed capture. It never re-issues a terminal failure by itself, so a
  capture refused during a hold has to be asked for again.

| Document | Edit |
|---|---|
| `content-fetch-outcome-reference.md` (9,998 of 10,000 tokens) | **Trimmed first:** the pre-0.19.1 DLQ key names and the 0.7.x fingerprint-key caveat are the first candidates, both history. Then the token, the taxonomy row, `status_code`, and the two places that call a 304 the only close with no DLQ entry |
| `content-fetch-issuer-contract.md` (10,000) | MUST-6 says every permanent failure reaches the DLQ. One clause, offset in the same paragraph. The brief said to avoid this file, but the sentence would be false |
| `content-capture-issuer-contract.md` | The `reason` row, the no-DLQ close, and the pacing step |
| `POLITENESS.md` | "Media holds" becomes every path's, plus the floor and the known limits |
| `replicator-boundaries.md` | One sentence: a floor the operator fixed may raise a published number, never lower it |
| `CONVENTIONS.md`, `STREAMS.md`, `ARCHITECTURE.md` | The second close with no DLQ entry; the new module |

## Known limits

- **A redirect that lands on a held host still gets through.** The check is on the URL the command
  named, as pacing is.
- **A page's subresources aren't checked.** Rendering a page that embeds a YouTube or Invintus
  player loads that player, held or not.
- **Only the four YouTube names share a key.** `music.youtube.com`, `youtube-nocookie.com` and
  `i.ytimg.com` don't.
- **A hold file named by hand must use the key.** A file called `youtu.be` is never read.
- **A YouTube bot challenge on a page fetch isn't recognised,** and sets no hold.

## Testing

Test-first, in the worktree. Every test uses a scratch holds directory, set by an autouse fixture so
no test can read the production path. Nothing is sent to YouTube or Invintus: origins are mocks.

- **Refusal, per path** (fetch, browser fetch, capture), through the real loop on the fake broker:
  the fact, the ack, the dedupe key, an empty DLQ, no call to the fetcher or browser, no pacer stamp.
- **The worker's own wiring with media off:** a hold refuses; removing the file lets the next
  command through in the same process.
- **A hold set during a pacing wait** refuses the waiting command.
- **`HoldBook`:** the four names, the trailing dot, the non-UTF-8 file, the unreadable directory.
- **The floor:** a policy of 0, 0.2 and 5 s; a fallback of 0; a host that merely ends in the letters
  `invintus.com`.
- **No hold is set:** a 429 or 503 from an Invintus host on a fetch or a capture stays transient,
  escalates the pacer and writes no file.
- **Media's existing hold and pacing tests** still pass, with the floor patched in its new place.

## Deploy and rollback

It owes a deploy: code only, with no new setting, unit or host config. The live check is a clean
boot on the new build and ordinary fetches completing as before. No real hold is needed, since no
host is held today. A rollback is safe, because the hold file's format doesn't change; the older
release just ignores holds outside media.

## Notices in other repos

Approved by the operator, 2026-12-28, to file at ship time:

- `CannObserv/cannobserv`: add `origin_refused` to `FetchFailedEvent`'s docstring, which asks to be
  kept in step.
- `CannObserv/watcher`: a notice of the new token. Our contract requires one in the same change.
- `CannObserv/archiver`: the same for captures, including that a refused capture isn't re-issued.
