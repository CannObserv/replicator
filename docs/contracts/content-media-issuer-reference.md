# The `content.media` issuer reference

**Status:** normative, and a companion to
[`content-media-issuer-contract.md`](content-media-issuer-contract.md). Everything here binds
Replicator's behaviour exactly as the contract does.

**What is here rather than there.** The contract carries what an issuer builds against: the
fields, the limits, the obligations and the `reason` registry. This file carries what the
operator sizes and debugs against: the measurements behind the limits, and how a stopped
delivery resumes. That keeps the contract short enough to read start to finish, the shape the
`content.fetch` and `content.replicate` contracts already have.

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

## How a delivery resumes (#371)

The contract's stop paragraph says a stopped command is redelivered at the next boot, which
re-hashes a finished file, continues a partial and resumes an upload's session. Each kind:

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
