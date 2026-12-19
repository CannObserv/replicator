"""Build the Gate B seed index from the staged cache (#362 §8). Read-only against GCS.

The operator staged Gate B's ``acquired/`` at ``gs://co-gcs-replicator/staging/gate-b/``:
one directory per acquisition, ``<info_id>-<url key>/``, holding ``analysis.opus`` (the
``analysis-audio/1`` copy) and ``meta.json`` (``raw_sha256`` and ``raw_bytes`` of the
original Gate B measured, its URL and role). This lists the prefix, checks the listing
against the counts the operator measured at the source, hashes every copy whole, and
writes the index ``REPLICATOR_MEDIA_SEED_INDEX_FILE`` names.

    uv run python -m scripts.import_gate_b --out /var/lib/replicator/media-seed.json \\
        --expect-entries 784 --expect-files 1838 --expect-bytes 7051734443

**A copy is indexed only when** its bytes hash to the md5 the listing reports, it
begins as Ogg Opus, and its ``meta.json`` names a 64-hex ``raw_sha256`` and a
positive ``raw_bytes``, and any ``analysis_sha256`` it records matches. One original
measured twice is one entry if both copies are the same bytes, and none if they
differ: which is the recipe's is not knowable here, so the worker encodes it.
``features/`` is never read.

**What the worker does with it:** after a fetch whose audio source has that
``raw_sha256`` and size, it reads the copy's md5 again and, if unchanged, copies it
server-side to ``blobs/<analysis_sha256>.bin`` (``method: adopted``). Otherwise it
encodes. Removing ``staging/`` afterwards is the operator's; an index naming a
removed copy costs an encode, never a wrong byte.

Run as the worker's identity (it reads ``co-gcs-replicator``) and **only once the
operator grants it on #362**: it downloads the whole cache, about 7 GB, streamed and
never written to disk.

Exit codes: ``0`` index written · ``1`` the listing does not match the counts, or
nothing was indexed · ``2`` usage.
"""

import argparse
import base64
import hashlib
import json
import os
import re
import sys
from collections import Counter
from collections.abc import Iterable, Iterator, Sequence
from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Protocol
from urllib.parse import urlsplit

DEFAULT_BUCKET = "co-gcs-replicator"
DEFAULT_PREFIX = "staging/gate-b/acquired/"
RECIPE = "analysis-audio/1"
ANALYSIS_NAME = "analysis.opus"
META_NAME = "meta.json"
_SHA256 = re.compile(r"[0-9a-f]{64}\Z")
# An Ogg page starts "OggS"; an Opus stream's first packet is "OpusHead", at byte 28
# of a first page with one segment. Enough to refuse a WAV or an MP3 named .opus.
_OGG, _OPUS_HEAD, _OPUS_AT = b"OggS", b"OpusHead", 28
_META_LIMIT = 1024 * 1024


@dataclass(frozen=True, slots=True)
class Listed:
    name: str
    size: int
    md5_b64: str | None


@dataclass(frozen=True, slots=True)
class Counts:
    entries: int
    files: int
    bytes: int


@dataclass(slots=True)
class Report:
    listing: Counts | None = None
    indexed: int = 0
    duplicates: int = 0
    conflicts: list[str] = field(default_factory=list)
    refused: dict[str, str] = field(default_factory=dict)
    by_host: dict[str, int] = field(default_factory=dict)


class Source(Protocol):
    """A bucket, read-only: a listing and a byte stream. Nothing here writes."""

    bucket: str

    def listing(self, prefix: str) -> Iterable[Listed]: ...

    def chunks(self, name: str) -> Iterable[bytes]: ...


class GcsSource:
    """The real bucket, on the caller's ADC."""

    def __init__(self, bucket: str, *, chunk_bytes: int = 8 * 1024 * 1024) -> None:
        from google.cloud import storage  # noqa: PLC0415 — only a real run needs it

        self.bucket = bucket
        self._bucket = storage.Client().bucket(bucket)
        self._chunk = chunk_bytes

    def listing(self, prefix: str) -> Iterator[Listed]:
        for blob in self._bucket.client.list_blobs(self.bucket, prefix=prefix):
            yield Listed(name=blob.name, size=int(blob.size or 0), md5_b64=blob.md5_hash)

    def chunks(self, name: str) -> Iterator[bytes]:
        with self._bucket.blob(name).open("rb", chunk_size=self._chunk) as f:
            while chunk := f.read(self._chunk):
                yield chunk


def _entry_of(name: str, prefix: str) -> str | None:
    rest = name[len(prefix) :]
    return rest.split("/", 1)[0] if "/" in rest else None


def count_listing(listing: Sequence[Listed], prefix: str) -> Counts:
    """Top-level entries, files and bytes: the three numbers measured at the source."""
    entries = {name for item in listing if (name := _entry_of(item.name, prefix)) is not None}
    return Counts(
        entries=len(entries), files=len(listing), bytes=sum(item.size for item in listing)
    )


def _read_meta(source: Source, name: str) -> dict:
    data = bytearray()
    for chunk in source.chunks(name):
        data += chunk
        if len(data) > _META_LIMIT:
            raise ValueError("meta.json is over 1 MiB")
    try:
        meta = json.loads(bytes(data))
    except ValueError as exc:
        raise ValueError("meta.json is not JSON") from exc
    if not isinstance(meta, dict):
        raise ValueError("meta.json is not JSON")
    raw_sha = meta.get("raw_sha256")
    if not isinstance(raw_sha, str) or not _SHA256.match(raw_sha):
        raise ValueError("meta.json has no valid raw_sha256")
    raw_bytes = meta.get("raw_bytes")
    if not isinstance(raw_bytes, int) or isinstance(raw_bytes, bool) or raw_bytes <= 0:
        raise ValueError("meta.json has no valid raw_bytes")
    return meta


def _verify_copy(source: Source, item: Listed) -> tuple[str, int]:
    sha, md5, size, head = hashlib.sha256(), hashlib.md5(), 0, b""
    for chunk in source.chunks(item.name):
        if len(head) < _OPUS_AT + len(_OPUS_HEAD):
            head += chunk[: _OPUS_AT + len(_OPUS_HEAD)]
        sha.update(chunk)
        md5.update(chunk)
        size += len(chunk)
    if not (head.startswith(_OGG) and head[_OPUS_AT : _OPUS_AT + 8] == _OPUS_HEAD):
        raise ValueError("analysis.opus is not Ogg Opus")
    if item.md5_b64 is None or base64.b64encode(md5.digest()).decode() != item.md5_b64:
        raise ValueError("analysis.opus md5 does not match the listing")
    if size != item.size:
        raise ValueError("analysis.opus size does not match the listing")
    return sha.hexdigest(), size


def build_index(
    source: Source, prefix: str, listing: Sequence[Listed] | None = None
) -> tuple[dict, Report]:
    """The seed index document and what happened to each entry."""
    listing = list(source.listing(prefix)) if listing is None else listing
    report = Report(listing=count_listing(listing, prefix))
    grouped: dict[str, dict[str, Listed]] = {}
    for item in listing:
        entry = _entry_of(item.name, prefix)
        if entry is not None and item.name in (
            f"{prefix}{entry}/{ANALYSIS_NAME}",
            f"{prefix}{entry}/{META_NAME}",
        ):
            grouped.setdefault(entry, {})[item.name.rsplit("/", 1)[1]] = item
    by_raw: dict[str, list[dict]] = {}
    for entry in sorted(grouped):
        files = grouped[entry]
        if META_NAME not in files:
            report.refused[entry] = "no meta.json"
            continue
        if ANALYSIS_NAME not in files:
            report.refused[entry] = "no analysis.opus"
            continue
        try:
            meta = _read_meta(source, files[META_NAME].name)
            analysis_sha, analysis_bytes = _verify_copy(source, files[ANALYSIS_NAME])
            # Gate B records the copy's own digest; a copy that differs isn't the one it made.
            recorded = meta.get("analysis_sha256")
            if isinstance(recorded, str) and recorded.lower() != analysis_sha:
                raise ValueError("analysis.opus sha256 does not match meta.json")
        except ValueError as exc:
            report.refused[entry] = str(exc)
            continue
        url = meta.get("url") if isinstance(meta.get("url"), str) else None
        by_raw.setdefault(meta["raw_sha256"], []).append(
            {
                "analysis_key": files[ANALYSIS_NAME].name,
                "analysis_sha256": analysis_sha,
                "analysis_md5": files[ANALYSIS_NAME].md5_b64,
                "analysis_bytes": analysis_bytes,
                "raw_bytes": meta["raw_bytes"],
                "url": url,
                "role": meta.get("role") if isinstance(meta.get("role"), str) else None,
                "entry": entry,
            }
        )
    entries: dict[str, dict] = {}
    hosts: Counter[str] = Counter()
    for raw_sha, candidates in sorted(by_raw.items()):
        if len({(c["analysis_sha256"], c["raw_bytes"]) for c in candidates}) > 1:
            report.conflicts.append(raw_sha)
            continue
        entries[raw_sha] = candidates[0]
        report.duplicates += len(candidates) - 1
        hosts[urlsplit(candidates[0]["url"] or "").hostname or "unknown"] += 1
    report.indexed = len(entries)
    report.by_host = dict(hosts)
    document = {
        "recipe": RECIPE,
        "bucket": source.bucket,
        "prefix": prefix,
        "generated_at": datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%S.%fZ"),
        "entries": entries,
    }
    return document, report


def _write_atomically(path: Path, document: dict) -> None:
    tmp = path.with_name(f".{path.name}.tmp")
    tmp.write_text(json.dumps(document, indent=1, sort_keys=True) + "\n", encoding="utf-8")
    os.replace(tmp, path)


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--bucket", default=DEFAULT_BUCKET)
    parser.add_argument("--prefix", default=DEFAULT_PREFIX)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--expect-entries", type=int, required=True)
    parser.add_argument("--expect-files", type=int, required=True)
    parser.add_argument("--expect-bytes", type=int, required=True)
    return parser


def main(argv: Sequence[str] | None = None, *, source: Source | None = None) -> int:
    args = _parser().parse_args(argv)
    prefix = args.prefix if args.prefix.endswith("/") else f"{args.prefix}/"
    source = source or GcsSource(args.bucket)
    listing = list(source.listing(prefix))
    counts = count_listing(listing, prefix)
    expected = Counts(args.expect_entries, args.expect_files, args.expect_bytes)
    if counts != expected:
        print(
            f"the listing of gs://{source.bucket}/{prefix} is {counts}, expected {expected}: "
            "a wrong prefix or an incomplete copy; nothing hashed, nothing written",
            file=sys.stderr,
        )
        return 1
    document, report = build_index(source, prefix, listing)
    print(
        json.dumps(
            {
                "listing": asdict(counts),
                "indexed": report.indexed,
                "duplicates": report.duplicates,
                "conflicts": report.conflicts,
                "refused": report.refused,
                "by_host": report.by_host,
            },
            indent=1,
            sort_keys=True,
        )
    )
    if not report.indexed:
        print("nothing was indexed; no index written", file=sys.stderr)
        return 1
    _write_atomically(args.out, document)
    return 0


if __name__ == "__main__":
    sys.exit(main())
