"""The Gate B seed-index importer (#362 §8): list, check the counts, verify, write.

Read-only against the bucket by construction: the source it is given has no write
method. Every copy is hashed whole, and its md5 checked against the listing, before
the index names it; the worker's adoption checks the md5 again before it copies.
"""

import base64
import hashlib
import json

import pytest

from scripts.import_gate_b import (
    Counts,
    Listed,
    build_index,
    count_listing,
    main,
)
from src.worker.media_store import SeedIndex

PREFIX = "staging/gate-b/acquired/"
OPUS = b"OggS" + b"\x00" * 24 + b"OpusHead" + b"x" * 64


def _md5(data: bytes) -> str:
    return base64.b64encode(hashlib.md5(data).digest()).decode()


class FakeSource:
    """A bucket prefix: names to bytes. Nothing here can write."""

    bucket = "co-gcs-example-permanent"

    def __init__(self, objects: dict[str, bytes], *, md5_override: dict[str, str] | None = None):
        self.objects = objects
        self.md5_override = md5_override or {}
        self.read: list[str] = []

    def listing(self, prefix):
        for name, data in sorted(self.objects.items()):
            if name.startswith(prefix):
                md5 = self.md5_override.get(name, _md5(data))
                yield Listed(name=name, size=len(data), md5_b64=md5)

    def chunks(self, name):
        self.read.append(name)
        data = self.objects[name]
        for i in range(0, len(data), 7):
            yield data[i : i + 7]


def _entry(key: str, raw: bytes, *, url="https://www.youtube.com/watch?v=dQw4w9WgXcQ", opus=OPUS):
    meta = {
        "url": url,
        "role": "source",
        "raw_sha256": hashlib.sha256(raw).hexdigest(),
        "raw_bytes": len(raw),
    }
    return {
        f"{PREFIX}{key}/analysis.opus": opus + key.encode(),
        f"{PREFIX}{key}/meta.json": json.dumps(meta).encode(),
    }


def test_the_counts_are_entries_files_and_bytes():
    source = FakeSource({**_entry("1-a", b"raw1"), **_entry("2-b", b"raw2")})
    source.objects[f"{PREFIX}2-b/features/x.npz"] = b"123"

    counts = count_listing(list(source.listing(PREFIX)), PREFIX)

    total = sum(len(v) for v in source.objects.values())
    assert counts == Counts(entries=2, files=5, bytes=total)


def test_an_index_names_each_verified_copy_by_its_raw_digest(tmp_path):
    raw = b"the original mp3"
    source = FakeSource(_entry("117794-k", raw))

    index, report = build_index(source, PREFIX)

    sha = hashlib.sha256(raw).hexdigest()
    entry = index["entries"][sha]
    opus = source.objects[f"{PREFIX}117794-k/analysis.opus"]
    assert entry["analysis_key"] == f"{PREFIX}117794-k/analysis.opus"
    assert entry["analysis_sha256"] == hashlib.sha256(opus).hexdigest()
    assert entry["analysis_md5"] == _md5(opus)
    assert entry["analysis_bytes"] == len(opus)
    assert entry["raw_bytes"] == len(raw)
    assert index["recipe"] == "analysis-audio/1"
    assert index["bucket"] == source.bucket
    assert report.indexed == 1
    # What the worker reads is what this writes.
    path = tmp_path / "seed.json"
    path.write_text(json.dumps(index))
    assert len(SeedIndex.load(path)) == 1


def test_a_copy_whose_bytes_disagree_with_the_listing_is_left_out():
    source = FakeSource(
        _entry("1-a", b"raw"), md5_override={f"{PREFIX}1-a/analysis.opus": _md5(b"other")}
    )

    index, report = build_index(source, PREFIX)

    assert index["entries"] == {}
    assert report.refused == {"1-a": "analysis.opus md5 does not match the listing"}


def test_a_copy_that_is_not_ogg_opus_is_left_out():
    source = FakeSource(_entry("1-a", b"raw", opus=b"RIFF....WAVEfmt "))

    index, report = build_index(source, PREFIX)

    assert index["entries"] == {}
    assert report.refused == {"1-a": "analysis.opus is not Ogg Opus"}


@pytest.mark.parametrize(
    ("meta", "why"),
    [
        (b"not json", "meta.json is not JSON"),
        (json.dumps({"raw_bytes": 3}).encode(), "meta.json has no valid raw_sha256"),
        (
            json.dumps({"raw_sha256": "ABC", "raw_bytes": 3}).encode(),
            "meta.json has no valid raw_sha256",
        ),
        (json.dumps({"raw_sha256": "0" * 64}).encode(), "meta.json has no valid raw_bytes"),
    ],
)
def test_a_meta_that_does_not_say_what_was_measured_is_left_out(meta, why):
    objects = _entry("1-a", b"raw")
    objects[f"{PREFIX}1-a/meta.json"] = meta
    source = FakeSource(objects)

    index, report = build_index(source, PREFIX)

    assert index["entries"] == {}
    assert report.refused == {"1-a": why}


def test_an_entry_missing_either_file_is_left_out():
    objects = _entry("1-a", b"raw")
    del objects[f"{PREFIX}1-a/meta.json"]
    source = FakeSource(objects)

    _, report = build_index(source, PREFIX)

    assert report.refused == {"1-a": "no meta.json"}


def test_one_original_measured_twice_is_one_entry_when_the_copies_agree():
    """Two Events can share a recording; the bitexact recipe makes one copy of it."""
    objects = {**_entry("1-a", b"same"), **_entry("2-b", b"same")}
    objects[f"{PREFIX}2-b/analysis.opus"] = objects[f"{PREFIX}1-a/analysis.opus"]
    source = FakeSource(objects)

    index, report = build_index(source, PREFIX)

    assert len(index["entries"]) == 1
    assert report.indexed == 1
    assert report.duplicates == 1


def test_one_original_with_two_different_copies_is_encoded_instead():
    """Which copy is the recipe's is not knowable here, so neither is adopted."""
    source = FakeSource({**_entry("1-a", b"same"), **_entry("2-b", b"same")})

    index, report = build_index(source, PREFIX)

    sha = hashlib.sha256(b"same").hexdigest()
    assert index["entries"] == {}
    assert report.conflicts == [sha]


def test_features_are_never_read():
    objects = _entry("1-a", b"raw")
    objects[f"{PREFIX}1-a/features/f.npz"] = b"big"
    source = FakeSource(objects)

    build_index(source, PREFIX)

    assert not [name for name in source.read if "/features/" in name]


def test_the_report_counts_youtube_first():
    source = FakeSource(
        {
            **_entry("1-a", b"y"),
            **_entry("2-b", b"t", url="https://m-download.invintus.com/9375922947/h_audio.mp3"),
        }
    )

    _, report = build_index(source, PREFIX)

    assert report.by_host == {"www.youtube.com": 1, "m-download.invintus.com": 1}


def test_main_refuses_a_listing_that_does_not_match_the_counts(tmp_path, capsys):
    source = FakeSource(_entry("1-a", b"raw"))
    out = tmp_path / "seed.json"

    code = main(
        [
            "--out",
            str(out),
            "--expect-entries",
            "784",
            "--expect-files",
            "2",
            "--expect-bytes",
            "1",
        ],
        source=source,
    )

    assert code == 1
    assert not out.exists()
    assert "784" in capsys.readouterr().err
    # Nothing was hashed: a wrong listing is a wrong prefix or an incomplete copy.
    assert source.read == []


def test_main_writes_the_index_atomically_and_prints_the_report(tmp_path, capsys):
    source = FakeSource(_entry("1-a", b"raw"))
    counts = count_listing(list(source.listing(PREFIX)), PREFIX)
    out = tmp_path / "seed.json"

    code = main(
        [
            "--out", str(out),
            "--expect-entries", str(counts.entries),
            "--expect-files", str(counts.files),
            "--expect-bytes", str(counts.bytes),
        ],
        source=source,
    )  # fmt: skip

    assert code == 0
    assert len(SeedIndex.load(out)) == 1
    report = json.loads(capsys.readouterr().out)
    assert report["indexed"] == 1
    assert report["listing"] == {"entries": 1, "files": 2, "bytes": counts.bytes}
    assert not list(tmp_path.glob("*.tmp"))


def test_a_meta_over_the_limit_says_so():
    """CR 12: an oversized meta.json is named as oversized, not as malformed."""
    objects = _entry("1-a", b"raw")
    objects[f"{PREFIX}1-a/meta.json"] = b" " * (1024 * 1024 + 1)
    source = FakeSource(objects)

    index, report = build_index(source, PREFIX)

    assert index["entries"] == {}
    assert report.refused == {"1-a": "meta.json is over 1 MiB"}


def test_a_copy_that_disagrees_with_gate_bs_own_digest_is_left_out():
    """CR 12: Gate B records the copy's sha256; bytes that differ from it are not its copy."""
    objects = _entry("1-a", b"raw")
    meta = json.loads(objects[f"{PREFIX}1-a/meta.json"])
    meta["analysis_sha256"] = "f" * 64
    objects[f"{PREFIX}1-a/meta.json"] = json.dumps(meta).encode()
    source = FakeSource(objects)

    index, report = build_index(source, PREFIX)

    assert index["entries"] == {}
    assert report.refused == {"1-a": "analysis.opus sha256 does not match meta.json"}


def test_a_copy_that_agrees_with_gate_bs_own_digest_is_kept():
    objects = _entry("1-a", b"raw")
    meta = json.loads(objects[f"{PREFIX}1-a/meta.json"])
    meta["analysis_sha256"] = hashlib.sha256(objects[f"{PREFIX}1-a/analysis.opus"]).hexdigest()
    objects[f"{PREFIX}1-a/meta.json"] = json.dumps(meta).encode()
    source = FakeSource(objects)

    index, report = build_index(source, PREFIX)

    assert report.refused == {}
    assert len(index["entries"]) == 1
