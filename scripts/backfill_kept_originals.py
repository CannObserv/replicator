"""Copy kept media originals filed before #388 into the permanent store (#406).

#388 keeps every new ``content.media`` original at ``blobs/<sha256>.bin`` in the
permanent bucket. An output filed before it has only its publication copy. This copies
each of those server-side, never by downloading, and writes the manifest that Archiver
imports to record ``kept_uri`` (archiver#709). Operator-run, one-off, no bus traffic.

**In**, on stdin: JSONL, ``{"content_fingerprint": <hex sha256>, "uri": "gs://…"}``, the
operator's export from Archiver (the query is on #406). **Out**, on stdout: JSONL, one
line per input line, with ``content_fingerprint``, ``outcome``, ``kept_uri``,
``size_bytes``, ``md5`` and ``reason``. Everything else goes to stderr.

``outcome`` is ``copied``, ``already_present``, ``refused``, or ``would_copy`` in a dry
run. **``kept_uri`` is set only after the object was read back and its size, md5 and
stamp checked**, and never in a dry run, so a dry run's manifest imports nothing. A
refusal's ``reason`` is ``<token>: <detail>``; ``transient`` is worth another run.

**Dry run by default; ``--apply`` writes, and only from a release** (#52): nobody here
can delete from the permanent bucket. Every write is create-if-absent, so a re-run or an
interrupted run is safe, and the worker can keep running. No publication object is
written, and nothing is deleted.

As the worker's identity, from the live release. That user can't reach ``/home``, but the
redirects are opened by the operator's own shell, so give them absolute paths::

    cd /srv/replicator/live && sudo -u replicator env \\
      GOOGLE_APPLICATION_CREDENTIALS=/etc/replicator/co-gcs-replicator-writer.json \\
      .venv/bin/python -m scripts.backfill_kept_originals \\
      < /home/exedev/outputs.jsonl > /home/exedev/dry-run.jsonl

then again with ``--apply``, into ``manifest.jsonl``.

Exit codes: ``0`` nothing refused · ``1`` at least one line refused · ``2`` usage, no
input, or ``--apply`` from a checkout.
"""

import argparse
import asyncio
import json
import logging
import re
import sys
from collections.abc import Iterable, Sequence
from dataclasses import asdict, dataclass
from typing import Any, TextIO

from co_core.pure.util.blobstore import (
    FINGERPRINT_RE,
    METADATA_CONTENT_SHA256,
    gcs_key,
    gcs_uri,
)

from src.core.config import DEFAULT_BLOB_TIMEOUT_SECONDS
from src.core.errors import TransientMediaError
from src.worker.checkout import checkout_refusal
from src.worker.media_fetch import FileFailed
from src.worker.media_store import DEFAULT_RETRY_DELAYS, ChunkedWriter, Digests

DEFAULT_PUBLICATION_BUCKET = "co-gcs-publication"
DEFAULT_PERMANENT_BUCKET = "co-gcs-replicator"
RETRY_DELAYS = DEFAULT_RETRY_DELAYS
# Only an upload sends chunks; a copy never does. The writer asks for a size anyway.
_CHUNK_BYTES = 256 * 1024


class Refused(Exception):
    """This line gets no copy, or no ``kept_uri``."""

    def __init__(self, token: str, detail: str) -> None:
        super().__init__(f"{token}: {detail}")


@dataclass(slots=True)
class Line:
    """One manifest line, in the manifest's field order. Refused until the last step says not."""

    content_fingerprint: str | None = None
    outcome: str = "refused"
    kept_uri: str | None = None
    size_bytes: int | None = None
    md5: str | None = None
    reason: str | None = None


@dataclass(slots=True)
class Summary:
    apply: bool
    copied: int = 0
    already_present: int = 0
    would_copy: int = 0
    refused: int = 0
    unstamped: int = 0
    bytes_copied: int = 0
    bytes_to_copy: int = 0


def _parse(text: str) -> tuple[str, str]:
    try:
        row = json.loads(text)
    except ValueError as exc:
        raise Refused("bad_line", f"not JSON ({exc})") from exc
    fingerprint = row.get("content_fingerprint") if isinstance(row, dict) else None
    uri = row.get("uri") if isinstance(row, dict) else None
    if not isinstance(fingerprint, str) or not FINGERPRINT_RE.match(fingerprint):
        raise Refused("bad_line", "content_fingerprint is not 64 lowercase hex characters")
    if not isinstance(uri, str):
        raise Refused("bad_line", "uri is not a string")
    return fingerprint, uri


async def _read(bucket: Any, name: str) -> Any:
    """The object's metadata, or ``None`` when it isn't there."""
    try:
        return await asyncio.to_thread(bucket.get_blob, name, timeout=DEFAULT_BLOB_TIMEOUT_SECONDS)
    except Exception as exc:
        status = getattr(exc, "code", None)
        terminal = isinstance(status, int) and 400 <= status < 500 and status not in (408, 429)
        raise Refused(
            "unreadable" if terminal else "transient",
            f"gs://{bucket.name}/{name}: {type(exc).__name__}: {exc}",
        ) from exc


def _stamp(stored: Any) -> str | None:
    return (stored.metadata or {}).get(METADATA_CONTENT_SHA256)


class Backfill:
    """Copies one output at a time between the two buckets it is given."""

    def __init__(self, client: Any, publication: str, permanent: str, *, apply: bool) -> None:
        self._source = client.bucket(publication)
        self._kept = client.bucket(permanent)
        self._writer = ChunkedWriter(
            self._kept,
            chunk_bytes=_CHUNK_BYTES,
            timeout_seconds=DEFAULT_BLOB_TIMEOUT_SECONDS,
            # Never set: an interrupted copy leaves nothing visible, and a re-run is safe.
            stop=asyncio.Event(),
            retry_delays=RETRY_DELAYS,
        )
        self.summary = Summary(apply=apply)

    async def line(self, text: str) -> Line:
        """What happened to one input line. Never raises for a line's own failure."""
        line = Line()
        try:
            await self._fill(line, text)
        except (Refused, FileFailed, TransientMediaError) as exc:
            if isinstance(exc, FileFailed):
                line.reason = f"{exc.reason.value}: {exc}"
            elif isinstance(exc, TransientMediaError):
                line.reason = f"transient: {exc}"
            else:
                line.reason = str(exc)
        setattr(self.summary, line.outcome, getattr(self.summary, line.outcome) + 1)
        return line

    async def _fill(self, line: Line, text: str) -> None:
        fingerprint, uri = _parse(text)
        line.content_fingerprint = fingerprint
        name = self._source_name(fingerprint, uri)
        source = await self._checked_source(fingerprint, uri, name)
        digests = Digests(sha256=fingerprint, md5_b64=source.md5_hash, size=source.size)
        line.size_bytes, line.md5 = digests.size, digests.md5_b64

        key = gcs_key(fingerprint)
        if not self.summary.apply:
            stored = await _read(self._kept, key)
            if stored is None:
                self.summary.bytes_to_copy += digests.size
                line.outcome = "would_copy"
                return
            self._check(stored, digests, created=False)
            line.outcome = "already_present"
            return

        written = await self._writer.copy_if_absent(
            key,
            source_bucket=self._source.name,
            source_name=name,
            content_type=source.content_type,
            digests=digests,
        )
        if written.created:
            self.summary.bytes_copied += digests.size
        stored = await _read(self._kept, key)
        if stored is None:
            raise Refused("read_back", f"{written.uri} is not there after the copy")
        self._check(stored, digests, created=written.created)
        line.outcome = "copied" if written.created else "already_present"
        line.kept_uri = gcs_uri(self._kept.name, fingerprint)

    def _source_name(self, fingerprint: str, uri: str) -> str:
        """The publication object's key: in that bucket, and naming these bytes."""
        root = f"gs://{self._source.name}/"
        if not uri.startswith(root):
            raise Refused("source_uri", f"{uri} is not in {root}")
        name = uri.removeprefix(root)
        if not re.search(rf"-{fingerprint}\.[A-Za-z0-9]+\Z", name):
            raise Refused("source_uri", f"{uri} does not end -{fingerprint}.<ext>")
        return name

    async def _checked_source(self, fingerprint: str, uri: str, name: str) -> Any:
        source = await _read(self._source, name)
        if source is None:
            raise Refused("source_missing", f"{uri} does not exist")
        if (stamp := _stamp(source)) != fingerprint:
            raise Refused("source_stamp", f"{uri} is stamped {stamp}, not {fingerprint}")
        if not source.md5_hash or source.size is None or not source.content_type:
            raise Refused(
                "source_incomplete",
                f"{uri} has md5 {source.md5_hash}, size {source.size}, type {source.content_type}",
            )
        return source

    def _check(self, stored: Any, digests: Digests, *, created: bool) -> None:
        """Refuse a kept object that isn't these bytes, or that names others.

        One already there without a stamp is accepted: md5 and size say its bytes are
        right, and this identity holds no ``update`` to add one.
        """
        uri = gcs_uri(self._kept.name, digests.sha256)
        if (stored.md5_hash, stored.size) != (digests.md5_b64, digests.size):
            raise Refused(
                "read_back" if created else "write_conflict",
                f"{uri} has md5 {stored.md5_hash} and size {stored.size}, the source "
                f"{digests.md5_b64} and {digests.size}",
            )
        stamp = _stamp(stored)
        if stamp is None and not created:
            self.summary.unstamped += 1
            print(f"{uri} carries no {METADATA_CONTENT_SHA256} stamp", file=sys.stderr)
        elif stamp != digests.sha256:
            raise Refused("read_back", f"{uri} is stamped {stamp}")
        print(f"{uri} read back: class {stored.storage_class}, stamp {stamp}", file=sys.stderr)


async def _run(backfill: Backfill, lines: Iterable[str], stdout: TextIO) -> None:
    for text in lines:
        # Flushed per line: what an interrupted run reports is what it did.
        print(json.dumps(asdict(await backfill.line(text))), file=stdout, flush=True)


def _gcs_client() -> Any:
    from google.cloud import storage  # noqa: PLC0415 — only a real run needs it

    return storage.Client()


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=(__doc__ or "").split("\n\n")[0])
    parser.add_argument("--apply", action="store_true", help="copy; without it, only report")
    parser.add_argument("--publication-bucket", default=DEFAULT_PUBLICATION_BUCKET)
    parser.add_argument("--permanent-bucket", default=DEFAULT_PERMANENT_BUCKET)
    return parser


def main(
    argv: Sequence[str] | None = None,
    *,
    client: Any = None,
    stdin: TextIO | None = None,
    stdout: TextIO | None = None,
) -> int:
    args = build_parser().parse_args(argv)
    # Not configure_logging(): its handler is stdout, which is the manifest here.
    logging.basicConfig(level=logging.INFO, stream=sys.stderr)
    if args.apply and (refusal := checkout_refusal()) is not None:
        print(refusal, file=sys.stderr)
        return 2
    lines = [text for text in (stdin or sys.stdin) if text.strip()]
    if not lines:
        print("no input lines on stdin", file=sys.stderr)
        return 2
    backfill = Backfill(
        client or _gcs_client(), args.publication_bucket, args.permanent_bucket, apply=args.apply
    )
    asyncio.run(_run(backfill, lines, stdout or sys.stdout))
    print(json.dumps(asdict(backfill.summary), indent=1), file=sys.stderr)
    return 1 if backfill.summary.refused else 0


if __name__ == "__main__":
    sys.exit(main())
