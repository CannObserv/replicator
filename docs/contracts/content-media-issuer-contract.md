# The `content.media` issuer contract

**Status: live on co-replicator** (#362, enabled 2026-12-20). `src/` runs a `content.media`
loop when `REPLICATOR_MEDIA_ENABLED` is set; it is off by default on every host. **Archiver may issue
only on a host whose `worker ready` reports `media: enabled`**: Replicator creates the group
`replicator.media` at `0`, then Archiver writes the stream. Like capture's, a group created
first means no command is skipped.

**What it does.** The loop fetches a recording once: YouTube through yt-dlp, TVW through
Invintus, anything else over plain HTTP. It writes the kept outputs to the issuer's
destination, makes the analysis rendition, and reports the outcome on `content.artifacts`
(archiver#410 §§2–8, cannobserv#861).

**Audience:** Archiver, the sole issuer ([archiver#662](https://github.com/CannObserv/archiver/issues/662)).

**Companions.** The wire models are co-core's `ContentMediaCommand`, `MediaStoredEvent` and
`MediaFailedEvent` (co-core 0.54.10, cannobserv#861; the kept originals 0.54.12, cannobserv#884). Their docstrings and cannobserv
`docs/change_bus/media.md` state the shape. This document states the limits, the obligations
and the `reason` registry. Why Replicator may make a rendition at all:
[the charter](replicator-boundaries.md#asked-and-answered--the-analysis-rendition-362-2026-12-17).

---

## What the command means

> **"Fetch the recording at `url` once, and give me these outputs of it."**

| Field | Meaning |
|---|---|
| `command_id` | The correlator, and the dedupe key (`replicator:cmd:media:<command_id>`). |
| `url` | `http(s)` only. Echoed on both facts. |
| `info_source_id` | Echoed, never read (#28). |
| `outputs` | One or more of `full`, `audio_track`, `audio_rendition`, `analysis-audio/1`, with no repeats. |
| `keep_originals` | `false` by default. `true` keeps each kept output in the permanent store as well as at the destination (#388, [below](#keeping-the-originals-388)). Retention is the issuer's policy, so it is a field, never a setting. |
| `kept_storage_class` | With `keep_originals` only: `STANDARD`, `NEARLINE`, `COLDLINE` or `ARCHIVE`, set on the permanent copy alone. `null` takes the bucket's default. Any other value, or a class without the opt-in, is refused `invalid_request_options`. |
| `destination` | Needed whenever a kept output (the first three) is asked for. `provider` must be `gcs`. `credentials_alias` must be provisioned here. `stems` must hold exactly one stem per kept output. `object_options`' `storage_class`, `cache_control` and `content_disposition` are set on each kept output Replicator creates, as `content.replicate` sets them; other keys are never sent, and a value the provider refuses (400) closes the output `invalid_destination`. Unset, an output takes the bucket's defaults. An object already at its key keeps its own: nothing is back-filled. `info_item_rep_spec_id` is echoed, never read. |

**The outputs:**

| Output | What it is | Where it goes |
|---|---|---|
| `full` | The video. Invintus's `.mp4` or a plain-HTTP file is kept verbatim. A YouTube video+audio pair is **remuxed** into one container, never re-encoded. | `<stem>-<sha256>.<ext>` under the alias |
| `audio_track` | The source's own audio. YouTube's audio format is kept verbatim. Anything else is a **stream copy** out of the video. | the same |
| `audio_rendition` | The platform's separate audio download, kept verbatim. Today only Invintus's `<hash>_audio.mp3`. | the same |
| `analysis-audio/1` | Ogg Opus: mono, 16 kHz, 24 kbps, bitexact, metadata stripped. It's made from the best audio fetched, or adopted from the Gate B cache. | `gs://co-gcs-replicator/blobs/<sha256>.bin`, the URI the `content.process` allowlist checks with `uri_for(digest)` |

`<ext>` comes from co-core's `extension_for_media_type`. Only its seven audio and video types,
six extensions (`mp4`, `webm`, `mkv`, `mp3`, `m4a`, `ogg`), are kept. Any other container fails that output
`media_unreadable`, so that no `.bin` reaches the issuer's tree.

## What Replicator does

1. **Refuses before any request**, in this order: the outputs, the keep-originals opt-in, then
   the destination (alias, provider, writer, each stem), then the source. A refusal is a terminal `media_failed` with
   no outputs, and the command is dead-lettered to `content.media.dlq`.
2. **Fetches only what the outputs need**, into one scratch directory per command:
   - **TVW:** `tvw.org/watch/?eventID=N` or `tvw.org/video/<slug>-N/`, never the page itself (it
     answers 403 to automation, cli#1557). The video and audio come from one Invintus lookup,
     sent as Gate B sends it (CannObserv/cli `scripts/gate_b.py`): `POST
     api.v3.invintus.com/v2/Event/getDetailed` with Invintus's public embedder headers. An event
     not `published` fails `extractor_failed`. The audio is the named `audioDownload` if it is `https` on an Invintus host, else
     `m-download.invintus.com/<client>/<hash>_audio.mp3`, and the video `<hash>.mp4`, the hash
     from `videoThumbnail`. With no hash, the video outputs fail `extractor_failed`. For
     `analysis-audio/1` alone, only the audio is fetched.
   - **YouTube:** yt-dlp, `bestvideo+bestaudio/best`. Every connection it opens goes through the
     SOCKS destination guard.
   - **Anything else:** plain HTTP behind the destination guard, each redirect hop checked, paced
     and held. A page (`text/html`) is refused `unsupported_source`.
   - **Google Drive:** refused `alias_unknown` until a `gdrive-<role>` source alias exists
     (#369).
3. **Keeps each output independently.** A file over the ceiling fails only the outputs that need
   it; the rest are still stored. A kept output is written **create-if-absent**: identical bytes
   already at the key count as stored, and different bytes fail `write_conflict`. Writes are
   chunked, so a stop is honoured between chunks. `keep_originals` adds a permanent copy first
   ([below](#keeping-the-originals-388)).
4. **Stores, then publishes.** `media_stored` if any output stored. Otherwise a terminal
   `media_failed` carrying every output's result. Either way the entry is acked and the dedupe key
   written.

**The fact.** `fetched[]` lists each file fetched: `url`, `via` (`invintus`, `youtube` or `http`),
`sha256`, `size_bytes`, `media_type`, `container_start_us` and `duration_us` (integer µs from
ffprobe, nullable, and a start may be negative) and `fetched_at`, when the file's last byte
arrived: for a file a stopped delivery finished, that earlier delivery's time. `outputs[]` gives one result
per output asked: `stored` with `content_fingerprint`, `uri`, `public_url`, `media_type`,
`size_bytes`, `source_sha256` and `method`; or `failed` / `not_applicable` with `reason`,
`detail` and `status_code`. A kept output's result may carry `kept_uri`, whatever its status
([below](#keeping-the-originals-388)). `method` is `fetched`, `remux`, `stream_copy`, `encoded` or
`adopted`. `tools` gives the versions of ffmpeg, libopus and yt-dlp, because two builds may
encode different bytes for the same rendition id.

**`fetched[].sha256` is the identity of what was measured, not the URL.** TVW has re-encoded
and re-trimmed archived events under the same eventID (cli#1576).

## Keeping the originals (#388)

With `keep_originals`, each kept output is **uploaded once** to the permanent store,
`gs://co-gcs-replicator/blobs/<sha256>.bin` (`uri_for`'s layout), resumable, stamped and at
`kept_storage_class`; then **copied server-side** to its destination key as the alias's writer,
with the destination's `object_options`.

**`kept_uri` is the only word that the bytes are kept.** It equals `uri_for(sha256)` and is
independent of `status`: an output whose copy failed is `failed` and still carries it, so it can
ride a `media_failed`. Read it; never derive it. It is null without the opt-in, on
`analysis-audio/1` and on `not_applicable`, and from a worker before co-core 0.54.12, which
decodes the opt-in away.

**Failures split by store.** A permanent-store failure is transient, so no output is filed without
its kept copy; so are a worker with no permanent-store writer (`worker ready`:
`media_keep_originals: unavailable`) and a copy whose source is gone (404). The copy itself
classifies as the upload: 403 `provider_disabled`, 400 `invalid_destination`, other bytes
`write_conflict`, 5xx, 408 or a timeout transient.

**The class is per object, set once.** The writer holds no `update`. The analysis copy keeps the
bucket's default. A colder class pays its retrieval on the copy, once per output, and its minimum
storage duration; at rest each original is stored twice. **The copy is stop-aware:** one rewrite
call per `REPLICATOR_BLOB_TIMEOUT_SECONDS`, the stop checked between them. A stop abandons it,
nothing shows at the destination, and the next delivery copies again; the upload isn't repeated.

## Limits, and the numbers to size against

| Setting | Default | What it bounds |
|---|---|---|
| `REPLICATOR_MEDIA_MAX_SECONDS` | **14,400 (4 h)** | The per-command deadline: fetch, encode and every write. An output not stored by then fails `deadline_exceeded`, and the fact is published. |
| `REPLICATOR_MEDIA_MAX_BYTES` | **12 GiB** | Any one file an output needs. The announced size is checked first, then the size counted while the file streams. It covers ~10.3 h of TVW video at the measured 1.256 GB/h (#372). A longer recording fails `full` and `audio_track` with `media_too_large`, and still keeps `audio_rendition` and the analysis copy. |
| `REPLICATOR_MEDIA_CLAIM_MIN_IDLE_MS` | **15,000,000 (4 h 10 m)** | The reclaim idle on `replicator.media`. Settings construction refuses one that does not exceed the deadline. Every other loop keeps `REPLICATOR_CLAIM_MIN_IDLE_MS`. |
| `REPLICATOR_MEDIA_DISK_RESERVE_BYTES` | 10 GiB | Free space a download or an encode must leave on the scratch filesystem, after what every other command in flight has claimed and not yet written. Short of it the command retries later (transient). It is what holds root under the 84% alarm, so it stays at least 16% of df's total (#372). |
| `REPLICATOR_MEDIA_CONCURRENCY` | 1 | Commands in flight per worker, 1 to 8: consumers `replicator-media-1`…`-N` (#370). Boot clamps it, never below 1, to what scratch holds: N × 1.07 × `REPLICATOR_MEDIA_MAX_BYTES` plus the reserve, against free space after the reap. Refused beside `REPLICATOR_MEDIA_CONSUMER_NAME`. |
| `REPLICATOR_MEDIA_UPLOAD_CHUNK_BYTES` | 16 MiB | One resumable-upload request, a multiple of 256 KiB, bounded by `REPLICATOR_BLOB_TIMEOUT_SECONDS`. A stop is honoured between chunks. |

The rest: `REPLICATOR_MEDIA_ENABLED` (off), `REPLICATOR_MEDIA_CONSUMER_GROUP` / `_NAME`
(`replicator.media`, `replicator-media-1`; a name is one loop), `REPLICATOR_MEDIA_SCRATCH_DIR`
(`/var/lib/replicator/media`, refused if it holds the blob tree, the holds or the seed index; boot
reaps a command's directory once its last delivery began more than `REPLICATOR_MEDIA_MAX_SECONDS`
plus `REPLICATOR_MEDIA_CLAIM_MIN_IDLE_MS` ago, 8 h 10 m by default), `REPLICATOR_MEDIA_HOLDS_DIR` (`/var/lib/replicator/media-holds`) and
`REPLICATOR_MEDIA_SEED_INDEX_FILE` (unset: every analysis copy encoded; an index that won't load
is logged and treated as empty). Enabling needs `REPLICATOR_PERMANENT_BUCKET`, where the analysis
copy lands.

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

**Archiver's reaper horizon must exceed the deadline plus the reclaim idle, with room for a
retry:** a command can run 4 h, fail transiently at the end, and wait 4 h 10 m before it is
redelivered. 24 h was suggested on archiver#662. **The broker's pending-age alert** must exceed
the reclaim idle (broker#185: 9 h suggested). Replicator's ACL grants no `XCLAIM`, so a running
command cannot heartbeat its entry.

**`REPLICATOR_MEDIA_CONCURRENCY` commands at a time per worker, one by default (#370).** Each
loop is serial and reads `count=1`, so a 4-hour command holds its loop, and only it, for 4 hours.
Fetch, replicate, persist and capture run beside them. A restart resumes each loop's stopped
command (#371, below). With N > 1:

- **TVW still drains one download at a time:** one per Invintus host, across commands, waited for
  inside the waiting command's own deadline. YouTube and plain HTTP take all N.
- **The boot clamp sizes each loop for TVW** (1.07×). A YouTube `full` holds audio, video and
  the remux at once, about 2× the largest file. A remux short of room retries on the reclaim,
  4 h 10 m later, and fetches its files again.
- **Room is claimed, not only checked:** each download claims what it has yet to write, each
  encode its estimate. A file of unannounced size claims nothing, as at N=1.
- **The deadline's egress is shared.** N downloads split one link, so `deadline_exceeded` rises if
  the deadline was sized for one.
- **The undelivered-age bound doesn't grow.** Each loop holds its own read of the stream back by
  at most one reclaim, and a new entry goes to the first free loop: still two handler durations.
- **Lowering N strands nothing permanently.** A dropped consumer's entries wait out one reclaim
  idle, and its kept scratch the boot reap. Nothing calls `XGROUP DELCONSUMER`.

## What the issuer must do

- **MUST** create nothing on `content.media` before `worker ready` reports `media: enabled`.
- **MUST** give each command a fresh `command_id`. A reused one is skipped for
  `REPLICATOR_DEDUPE_TTL_SECONDS` once it has completed.
- **MUST** name a destination whose `stems` match the kept outputs exactly, one stem per output.
- **MUST** treat `fetched[].sha256` as the identity of the recording.
- **MUST** re-issue on silence past the reaper horizon above: a stop leaves a command pending with
  no fact, and the next boot or the reclaim resumes it.
- **MAY** set `keep_originals` on any command once it has co-core 0.54.12. It **MUST** read what
  was kept from each output's `kept_uri`, not from `worker ready`.
- **SHOULD** issue YouTube first: a channel can remove a video, while TVW can be fetched again from
  Invintus (archiver#410 §8).
- **SHOULD NOT** ask for `audio_rendition` from YouTube or plain HTTP. It is `not_applicable`
  (`no_rendition`) there.

## Politeness

Each HTTP request is paced by fetch's pacer, one at a time per host across commands, so an
origin's tolerance is one number. yt-dlp's requests are its own and aren't. **Invintus**
(`api.v3.invintus.com` and `m-download.invintus.com`) has a floor of 1 request a second per host,
and serves one download at a time per host, as `co-replicator/1.0`. **The first 429 or 503 from an Invintus host, or a 403 from its API,
holds that host.** The command closes `origin_refused`. Every later command for that host
is refused `origin_refused` before any request, until an operator removes the hold file
`REPLICATOR_MEDIA_HOLDS_DIR/<host>` (`rm`). The file names the URL, the status and the time, and
it survives a restart. Details: [POLITENESS.md](../POLITENESS.md#media-holds-362).
**YouTube is held the same way** (#384), under one key, `www.youtube.com`, when a yt-dlp run
reports a bot challenge (`not a bot`), a captcha, `rate-limited by YouTube`, or any HTTP 429.
An age prompt, a removed video and a 403 are about one video and hold nothing. Any other HTTP
host's 429 is fetch's: the pacer backs off, honouring `Retry-After`, and the command retries.

## What Replicator refuses: the `reason` registry

The first nine are fixed by co-core's shape. The rest are Replicator's, spelled as fetch's
wherever the remedy is fetch's.

| `reason` | Where | Meaning, and the remedy |
|---|---|---|
| `invalid_request_options` | command | An unknown or repeated output, a destination missing or unneeded, stems that don't match, an unknown `kept_storage_class`, or a class without `keep_originals`. Fix the command. |
| `unsupported_source` | command / output | No extractor serves the URL: a TVW page that is neither `/watch?eventID=N` nor `/video/<slug>-N/`, an Invintus URL with no eventID, or a plain-HTTP URL that answers with a page. |
| `alias_unknown` | command | The destination alias isn't provisioned here, or the source is Google Drive (no source alias yet). |
| `provider_disabled` | command / output | A provider other than `gcs`, or one the binding doesn't name; the alias has no writer here (the release check, or credentials that won't build); or the provider refused the write (403). |
| `invalid_destination` | command / output | A stem is not a usable key under the alias's root, or the provider answered 400. |
| `media_too_large` | output | A file the output needs is over `REPLICATOR_MEDIA_MAX_BYTES`. `detail` gives the size, announced or observed. |
| `origin_refused` | output | An Invintus host answered 429 or 503, or its API 403; or YouTube answered a bot challenge, a captcha or a 429 (#384); or the host is held from an earlier one. Retrying is the operator's call, after removing the hold. |
| `source_is_audio` | output, `not_applicable` | `audio_track` of an audio-only item. |
| `no_rendition` | output, `not_applicable` | `audio_rendition` where the platform publishes none (YouTube, HTTP), or Invintus answered 403, 404 or 410 for the MP3. |
| `not_fetchable` | command / output | Not `http(s)` with a host, a hop that isn't, or more than 10 redirects. |
| `destination_refused` | output | The URL, a redirect hop, or a connection yt-dlp opened reached loopback, RFC 1918 or the tailnet (#89, #95). |
| `http_status` | output | A download answered a terminal non-2xx. `status_code` gives it. |
| `extractor_failed` | output | yt-dlp or the Invintus lookup couldn't name the media (a removed or age-gated video, a lookup with no hash). |
| `media_unreadable` | output | ffprobe or ffmpeg rejected the bytes, the stream the output needs is absent, or the container isn't one of the seven kept types. |
| `deadline_exceeded` | output | `REPLICATOR_MEDIA_MAX_SECONDS` passed before the output was stored. |
| `write_conflict` | output | Different bytes already sit at the output's content-addressed key. |

**Transient, never a fact:** a broker or provider outage, a 5xx or 408 (and a 429 outside
Invintus), a DNS failure, a
timeout, a full disk (`REPLICATOR_MEDIA_DISK_RESERVE_BYTES`), a stop, and the kept-original
cases [above](#keeping-the-originals-388). The entry stays pending
and is redelivered after the reclaim idle.

## The Gate B cache (`method: adopted`)

`scripts/import_gate_b.py` turns the staged `gs://co-gcs-replicator/staging/gate-b/acquired/` into
the seed index `REPLICATOR_MEDIA_SEED_INDEX_FILE` names. It checks each copy against the listing's
md5 and confirms it is Ogg Opus. After a fetch whose audio source has a recorded `raw_sha256` and
`raw_bytes`, the worker re-reads the copy's md5 and copies it server-side to
`blobs/<sha256>.bin`. A missing or changed copy is encoded instead, so the index costs time, never
a wrong byte. **Running the import, and removing `staging/` afterwards, are operator acts on #362.**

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

## Enabling it on a host

All operator acts, in order:

1. **The broker:** `content.media` and `content.media.dlq` granted to `replicator`, including
   `XGROUP CREATE` (broker#185).
2. **The destination:** done. Media writes through the existing `gcs-publication` binding to
   `co-gcs-publication` (cli#1558, 2026-12-19): its writer holds `objectCreator`, and the bucket's
   `allUsers` read covers the read before each write. Also `create` on `co-gcs-replicator`, which
   persist already holds. The kept-originals copy (#388) needs the alias's writer to `get` from
   `co-gcs-replicator`; `co-gcs-publication-writer` holds `objectViewer` there since #114.
3. **`/etc/replicator/.env`:** `REPLICATOR_MEDIA_ENABLED=true`. Optionally
   `REPLICATOR_MEDIA_SEED_INDEX_FILE`. [The limits](#limits-and-the-numbers-to-size-against) list the rest.
4. **Deploy and restart.** Then check that `worker ready` reports `media: enabled`, `media_group`,
   `media_max_seconds`, `media_max_bytes`, `media_disk_reserve_bytes`, `media_seed_entries` and
   `media_keep_originals` (`supported`, or `unavailable` when the permanent-store writer won't
   build).
5. **Tell Archiver** the group exists (archiver#662).

ffmpeg (with libopus) and ffprobe come from apt (6.1.1 on co-replicator, 2026-12-18), patched with
the host and never installed by a deploy. yt-dlp rides the release's venv, so a deploy updates it
and Dependabot proposes the bumps.

**A stop abandons a media command; it does not drain it, and the next boot resumes it (#371).** The
handler cancels the work, kills its subprocess group and leaves the entry pending, its scratch
directory kept. At boot the media loop reads its own pending entries (`XREADGROUP … <id>`, one
pass) before any new command, so the stopped command comes back at once rather than after the
reclaim idle. That read counts as a delivery: it advances `times_delivered` (valkey 7.2.14), as a
reclaim does. The next delivery re-hashes a finished file instead of fetching it, continues a
partial, and resumes an upload's session:

- **HTTP and Invintus** continue with `Range` and `If-Range`, appending only to a `206` that starts
  at the kept size, of the recorded total, under the same strong `ETag` (else `Last-Modified`).
  Anything else, a `416` included, restarts the file. TVW re-encodes under one eventID
  (cli#1576), so two encodes are never spliced. Invintus is resolved again on every delivery.
- **YouTube** runs `-J` again on every delivery, since the googlevideo URLs expire. A part
  continues (`--part --continue`) only when the new plan names the same format id and exact
  `filesize`; a format announced only approximately runs `--no-part`.
- **Uploads** keep the resumable session URI in the command's directory, 0600 in a 0700
  directory, deleted when final and never logged. It is bound to the file's md5.
- **The sha256 is always of the whole file**, re-read, never carried from a partial run.

A transient failure with no stop deletes the directory, as does a published fact: its reclaim is
hours away, and kept scratch would sit beside new commands. A stop's worst case for one entry
becomes about 8 h (a delivery, then the next in full). So the deadline is outside
`TimeoutStopSec`'s budget. Inside it: one upload chunk in flight, one kept-original rewrite call
(`REPLICATOR_BLOB_TIMEOUT_SECONDS`), or one Gate B adoption copy (`REPLICATOR_REPLICATE_WRITE_TIMEOUT_SECONDS`), alongside the other loops'
drains.

## Charter check

**Test 1:** every byte is content-addressed and rebuildable by re-fetch. The holds are host state
an operator clears, not per-resource history. A stopped command's kept scratch (#371) is a cache of
the same bytes, rebuildable by re-fetch, reaped on a bound derived from the deadline and the
reclaim idle; it records nothing about a resource beyond one command. A kept original (#388) is
content-addressed bytes kept on the issuer's request, as persist keeps them, under the same
layout. **Test 2:** the pacer, the holds, the disk reserve
and the egress guard are cross-command resources only the fetcher sees; keeping originals, and
their class, is the issuer's field, not a setting. **Test 3:** `info_source_id` and
`info_item_rep_spec_id` are echoed, never read (`media_reporter.py` is on
`DOMAIN_ECHO_MODULES`, `media.py` is not); #388 echoes nothing new.

**The one rendition is the charter's settled carve-out** ([the
charter](replicator-boundaries.md#asked-and-answered--the-analysis-rendition-362-2026-12-17)),
on four conditions:

1. **The recipe is a constant, not a parameter.** `ANALYSIS_RECIPE` in `media_tools.py`; a command
   names the rendition id and nothing about how it is made. A second recipe is a new id, a co-core
   change and a charter edit, never a setting.
2. **Its output is content-addressed and rebuildable.** `blobs/<sha256>.bin` in the permanent
   store, encoded and addressed by this process, re-derivable from the kept original.
3. **The toolchain is reported, not hidden.** Every fact carries `tools`.
4. **No interpretation.** Nothing here reads the audio: no transcript, alignment or feature; those
   are `content.process` (Processor). The kept outputs are verbatim bytes or a stream copy.
