# `content.media`: hold YouTube after a refusal (#384)

**Status:** being built on `feat/384-youtube-hold`. The brief is the #384 pre-flight
(issuecomment-7873428043), reviewed in issuecomment-7873496769. On 2026-12-19 the operator decided
that a 429 holds YouTube too.

## Problem

On 2026-12-19 YouTube bot-challenged co-replicator's egress (#362 issuecomment-7864398490).
yt-dlp's `Sign in to confirm you're not a bot` closes the command `extractor_failed`, but nothing
holds YouTube afterwards. A queued backlog (189 YouTube Events in Gate B) would then send 189
refused lookups in a row from a host YouTube has already flagged. The Invintus hold
(`HoldBook`, #362) exists to stop exactly this kind of escalation, and YouTube's path never reads
it.

## Decisions

1. **One key: `www.youtube.com`.** `classify_source` rewrites every YouTube form to
   `https://www.youtube.com/watch?v=<id>` before yt-dlp runs. googlevideo is only ever reached by
   yt-dlp, inside a command the hold has already stopped. The existing `HoldBook` is reused
   unchanged, and an operator clears the hold with
   `rm REPLICATOR_MEDIA_HOLDS_DIR/www.youtube.com`.
2. **What holds YouTube:** a case-insensitive substring in the failed yt-dlp run's stderr tail.

   | Marker | Source |
   |---|---|
   | `not a bot` | YouTube's bot challenge, passed through by yt-dlp. Matched with either apostrophe. |
   | `captcha challenge` | yt-dlp's `YouTube is requiring a captcha challenge before playback`. |
   | `rate-limited by youtube` | yt-dlp's rewrite of `This content isn't available, try again later`. |
   | `http error 429` | Any 429 in the run, including a googlevideo fragment 429 printed as a retry `WARNING`. **Operator's decision.** |

   **Never the shared prefix `Sign in to confirm`**, which `… your age` also carries. An
   age-gated, removed or private video, and `HTTP Error 403` (a per-format, per-URL expiry),
   stay `extractor_failed`, because each says something about one video, not about the host.
3. **Order in classification:** a SOCKS refusal (`destination_refused`), then the hold markers,
   then the transient markers, then `extractor_failed`. The hold markers come before the
   transient ones, since `HTTP Error 429` used to be transient.
4. **Where.** `_run_guarded`, which every yt-dlp run passes through (the plan's `-J` and each
   download):
   - It calls `fetcher.refuse_if_held(url)` before the SOCKS guard opens.
   - On a marker, it writes the hold and raises `FileFailed(origin_refused)`.
   - `_classify` stays pure.
   - A kept whole file (`reuse_whole`) returns before `_run_guarded`, so it makes no request and
     isn't refused.
5. **The hold's record:** status `429` for a 429 (CR 4), otherwise `0`, since a challenge has
   no HTTP status. `detail` holds the URL and the marker. `refuse_if_held` renders `HTTP <n>` when the status is known, and
   otherwise the `detail`, instead of today's `HTTP ?`.
6. **No new setting, unit or env change.** `REPLICATOR_MEDIA_HOLDS_DIR` already exists.

## Contract change

The media `reason` registry changes meaning in two rows:

- **`origin_refused`** gains YouTube's four markers and the YouTube hold.
- **`extractor_failed`** drops "a bot challenge".

The Politeness section and `docs/POLITENESS.md` § Media holds each gain YouTube's hold.

**For Archiver this is behaviour-neutral today.** Archiver reads `terminal`, and both reasons are
terminal (pre-flight finding 7). A YouTube 429 used to leave the command pending and now closes
it, so a 429 command's fact arrives in minutes instead of after reclaims. The notice to
CannObserv/archiver#410 is the operator's call.

## Accepted limitations

- **A yt-dlp run already in flight isn't stopped** when another command sets the hold. It is
  refused at its next run. N is 1 live.
- **A plain-HTTP source on a googlevideo URL isn't held.** Those URLs expire within hours, and no
  issuer sends one.
- **A googlevideo 429 that yt-dlp later recovered from still holds**, if the run then failed for
  another reason. This follows from the operator's decision: any 429 is the host's signal.
- **Matching on text ties the hold to yt-dlp's and YouTube's wording.** A rewording turns a
  challenge back into `extractor_failed`, which fails each command without holding YouTube.
  That is today's behaviour, not a worse one. The tests pin the texts yt-dlp `2026.12.12`
  emits.
- **Resuming YouTube takes an `rm` and a re-issue.** A held command closes. It is not retried.
