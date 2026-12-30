# The `content.media` issuer reference

**Status:** normative, and a companion to
[`content-media-issuer-contract.md`](content-media-issuer-contract.md). Everything here binds
Replicator's behaviour exactly as the contract does.

**What is here rather than there.** The contract carries what an issuer builds against: the
fields, the limits, the obligations and the `reason` registry. This file carries what the
operator runs, sizes and debugs against: the measurements behind the limits, what more than one
command at a time needs, how a stopped delivery resumes, and the Gate B import. That keeps the
contract short enough to read start to finish, the shape the `content.fetch` and
`content.replicate` contracts already have.
What yt-dlp prints that holds YouTube is here too (#459).

## The deadline and the ceiling

The deadline and the ceiling rest on one TVW command (117794, #362, 2026-12-20): 1.256 GB/h of
video, a download of ~11 Mbit/s measured from scratch growth, and uploads of at least ~45 Mbit/s,
derived from its 637.3 s from claim to fact. On those rates an 8 h hearing (~10 GB) projects to
~2.6–2.8 h inside the 4 h deadline. One sample at one hour: a download below ~6.4 Mbit/s fails
that hearing `deadline_exceeded` after 4 h, where the 6 GiB ceiling refused it `media_too_large`
at once, and a full 12 GiB file needs ~7.2 Mbit/s before its upload. #372 records the first long
command's time. The ceiling is sized against the disk too:
co-replicator's root is 60 GiB (#372), with df's total at 60.46 GB and 33.1 GB under the 84%
alarm, measured 2026-12-20. A remux holds the parts and the result at once. Boot's clamp fits
N=2 at 12 GiB, with 4.4 GB of slack.

## More than one command at a time (#370)

With `REPLICATOR_MEDIA_CONCURRENCY` above 1:

- **The boot clamp sizes each loop for TVW** (1.07×). A YouTube `full` holds audio, video and
  the remux at once, about 2× the largest file. A remux short of room retries on the reclaim,
  4 h 10 m after its delivery, and fetches its files again.
- **Room is claimed, not only checked:** each download claims what it has yet to write, each
  encode its estimate. A file of unannounced size claims nothing, as at N=1.
- **Lowering N strands nothing permanently.** A dropped consumer's entries wait out one reclaim
  idle, and its kept scratch the boot reap. Nothing calls `XGROUP DELCONSUMER`.

## What holds YouTube

Invintus is held on an HTTP status, YouTube on yt-dlp's output. The hold itself, a file per host, is
[POLITENESS.md](../POLITENESS.md#how-media-sets-one)'s.
Which marker's hold ends by itself: [how a hold ends](../POLITENESS.md#how-a-hold-ends-446).

**YouTube is held too (#384), on what yt-dlp prints.** A run whose stderr names a bot challenge
(`not a bot`, either apostrophe), `captcha challenge`, `rate-limited by YouTube` or `HTTP Error
429` holds `www.youtube.com`, the one host every YouTube form is rewritten to before yt-dlp runs.
googlevideo is reached only inside a run the hold has already stopped. The hold is checked before
each yt-dlp run; a kept whole file needs no run, so it is still reused. The file's `status` is
`429` for a 429 and `0` otherwise, and its `detail` names the marker and the URL. The marker is
`not a bot` because the age prompt shares the `Sign in to confirm` prefix: an age-gated, removed or
403'd video fails `extractor_failed` and holds nothing. A yt-dlp run already in
flight when another command sets the hold runs to its end.

## The kept-original copy (#388)

Rehearsed on the test twins at the 12 GiB ceiling, 2026-12-21: `co-gcs-test-replicator` to
`co-gcs-test-publication`, one `Blob.rewrite` per call, as `ChunkedWriter.copy_if_absent` runs it.

| Copy | Calls | Longest call | Elapsed |
|---|---|---|---|
| `STANDARD` → `STANDARD` | 1 | 0.17 s | 0.2 s |
| `COLDLINE` → `STANDARD` | 7 | 27.9 s | 181 s |

A same-class copy is one call: GCS finishes it without moving bytes. A cross-class copy is sliced
by time, not bytes: six calls of 27.4–27.9 s, ~1.3–2.9 GB each, then the remainder. A stop 30 s
into a cross-class copy returned 25.5 s later, with the call in flight. So
`maxBytesRewrittenPerCall` isn't needed (design decision 4's bound was ~120 s), but the blob
timeout's 30 s left 2 s of margin: each call is bounded at 60 s instead
(`REWRITE_CALL_TIMEOUT_SECONDS`), with the client's retry off, since it would hold one call up
to 120 s on a timeout; a hiccup re-sends the same token on the writer's own retry delays.
Restarting a stopped copy costs at most its elapsed time again, about 3 min at the ceiling, so the
rewrite token isn't persisted.

## How a delivery resumes (#371)

The contract's stop paragraph says a stopped command is redelivered at the next boot, which
re-hashes a finished file, continues a partial and resumes an upload's session. The boot read
counts as a delivery: it advances `times_delivered` (valkey 7.2.14), as a reclaim does. Each kind:

- **HTTP and Invintus** continue with `Range` and `If-Range`, appending only to a `206` that starts
  at the kept size, of the recorded total, under the same strong `ETag` (else `Last-Modified`).
  Anything else, a `416` included, restarts the file. TVW re-encodes under one eventID
  (cli#1576), so two encodes are never spliced. Invintus is resolved again on every delivery.
  Within one delivery, a break that left the part longer than before spends no retry: only
  consecutive breaks that kept nothing new do (30 s, then 120 s, then transient). Invintus cut
  a TVW MP4 every ~2.5 min on 2026-12-21, and the deadline still bounds the run.
- **YouTube** runs `-J` again on every delivery, since the googlevideo URLs expire. A part
  continues (`--part --continue`) only when the new plan names the same format id and exact
  `filesize`; a format announced only approximately runs `--no-part`.
- **Uploads** keep the resumable session URI in the command's directory, 0600 in a 0700
  directory, deleted when final and never logged. It is bound to the file's md5.
- **The sha256 is always of the whole file**, re-read, never carried from a partial run.

## Importing the Gate B cache (#362)

**Only the operator runs this** (#362). It ran on 2026-12-19: 782 copies indexed.

The import reads the whole staged cache (about 7 GB) on the worker's identity, streamed and never
written to disk. A listing that misses the counts exits 1 before anything is hashed:

```bash
cd /srv/replicator/live && sudo -u replicator env \
  GOOGLE_APPLICATION_CREDENTIALS=/etc/replicator/co-gcs-replicator-writer.json \
  .venv/bin/python -m scripts.import_gate_b \
  --out /var/lib/replicator/media-seed.json \
  --expect-entries 784 --expect-files 1838 --expect-bytes 7051734443
```

Then set `REPLICATOR_MEDIA_SEED_INDEX_FILE=/var/lib/replicator/media-seed.json` and restart. The
report gives `indexed`, `duplicates`, `conflicts`, `refused` and `by_host`.
