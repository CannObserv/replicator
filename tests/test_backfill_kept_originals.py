"""The kept-originals backfill (#406): publication → permanent, server-side, with a manifest.

The copy itself is the real ``ChunkedWriter.copy_if_absent`` over an in-memory GCS, so
what is tested is what the operator runs. A manifest line's ``kept_uri`` is what Archiver
records (archiver#709), so most of these ask one question: when is it null?
"""

import base64
import hashlib
import io
import json
from types import SimpleNamespace

import pytest

from scripts import backfill_kept_originals as backfill

PUBLICATION = "example-publication-bucket"
PERMANENT = "example-permanent-bucket"
DATA = b"the whole recording"
SHA = hashlib.sha256(DATA).hexdigest()
OTHER_SHA = "f" * 64
KEY = f"media/wa/2026-12-20-full-{SHA}.mp4"
KEPT = f"blobs/{SHA}.bin"
KEPT_URI = f"gs://{PERMANENT}/{KEPT}"


def _md5(data):
    return base64.b64encode(hashlib.md5(data).digest()).decode()


class Coded(Exception):
    def __init__(self, code):
        super().__init__(f"HTTP {code}")
        self.code = code


def _object(data=DATA, *, stamp=SHA, content_type="video/mp4", **changed):
    fields = {
        "md5_hash": _md5(data),
        "size": len(data),
        "metadata": None if stamp is None else {"co-content-sha256": stamp},
        "content_type": content_type,
        "storage_class": "STANDARD",
    }
    return SimpleNamespace(**{**fields, **changed})


class FakeBlob:
    def __init__(self, bucket, name):
        self.bucket, self.name = bucket, name
        self.metadata = self.content_type = self.md5_hash = self.storage_class = None
        self.public_url = f"https://storage.googleapis.com/{bucket.name}/{name}"

    def exists(self, timeout=None, retry=None):
        return self.name in self.bucket.objects

    def rewrite(self, source, *, token=None, if_generation_match=None, timeout=None, retry=None):
        gcs = self.bucket.client
        gcs.rewrites.append((source.bucket.name, source.name, self.bucket.name, self.name))
        assert if_generation_match == 0, "a copy must never replace an object"
        if gcs.rewrite_error is not None:
            raise gcs.rewrite_error
        found = source.bucket.objects[source.name]
        self.md5_hash = found.md5_hash
        self.bucket.objects[self.name] = SimpleNamespace(
            md5_hash=found.md5_hash,
            size=found.size,
            metadata=self.metadata,
            content_type=self.content_type,
            storage_class=self.storage_class or "STANDARD",
        )
        gcs.after_rewrite(self.bucket.objects[self.name])
        return None, found.size, found.size


class FakeBucket:
    def __init__(self, client, name):
        self.client, self.name = client, name
        self.objects = client.objects.setdefault(name, {})

    def get_blob(self, name, timeout=None):
        if (error := self.client.read_errors.get((self.name, name))) is not None:
            raise error
        return self.objects.get(name)

    def blob(self, name):
        return FakeBlob(self, name)


class FakeGcs:
    """Two buckets in memory. There is no delete, so a script that tried one would fail."""

    def __init__(self, publication=None, permanent=None):
        self.objects = {
            PUBLICATION: {KEY: _object()} if publication is None else publication,
            PERMANENT: permanent or {},
        }
        self.rewrites = []
        self.rewrite_error = None
        self.read_errors = {}
        self.after_rewrite = lambda stored: None

    def bucket(self, name):
        return FakeBucket(self, name)


def _line(fingerprint=SHA, uri=f"gs://{PUBLICATION}/{KEY}"):
    return json.dumps({"content_fingerprint": fingerprint, "uri": uri})


@pytest.fixture(autouse=True)
def _a_release(monkeypatch):
    monkeypatch.setattr(backfill, "checkout_refusal", lambda: None)
    monkeypatch.setattr(backfill, "RETRY_DELAYS", (0.0, 0.0))


def _run(gcs, *lines, apply=True):
    out = io.StringIO()
    argv = ["--publication-bucket", PUBLICATION, "--permanent-bucket", PERMANENT]
    code = backfill.main(
        [*argv, "--apply"] if apply else argv,
        client=gcs,
        stdin=io.StringIO("\n".join(lines) + "\n"),
        stdout=out,
    )
    return code, [json.loads(line) for line in out.getvalue().splitlines()]


def test_a_kept_output_is_copied_under_its_digest_and_reported():
    gcs = FakeGcs()

    code, manifest = _run(gcs, _line())

    assert code == 0
    assert manifest == [
        {
            "content_fingerprint": SHA,
            "outcome": "copied",
            "kept_uri": KEPT_URI,
            "size_bytes": len(DATA),
            "md5": _md5(DATA),
            "reason": None,
        }
    ]
    assert gcs.rewrites == [(PUBLICATION, KEY, PERMANENT, KEPT)]
    stored = gcs.objects[PERMANENT][KEPT]
    assert stored.content_type == "video/mp4"
    assert stored.metadata == {"co-content-sha256": SHA}
    assert stored.storage_class == "STANDARD"


def test_the_defaults_are_the_production_buckets():
    """``kept_uri`` must be exactly this layout, or Archiver refuses the line."""
    args = backfill.build_parser().parse_args([])

    assert args.apply is False
    assert args.publication_bucket == "-".join(("co", "gcs", "publication"))
    assert args.permanent_bucket == "-".join(("co", "gcs", "replicator"))


def test_a_dry_run_writes_nothing_and_offers_nothing_to_import():
    gcs = FakeGcs()

    code, (line,) = _run(gcs, _line(), apply=False)

    assert code == 0
    assert (line["outcome"], line["kept_uri"]) == ("would_copy", None)
    assert gcs.rewrites == [] and gcs.objects[PERMANENT] == {}


def test_a_dry_run_names_an_object_already_there_but_no_kept_uri():
    gcs = FakeGcs(permanent={KEPT: _object()})

    code, (line,) = _run(gcs, _line(), apply=False)

    assert code == 0
    assert (line["outcome"], line["kept_uri"]) == ("already_present", None)


def test_equal_bytes_already_there_are_reported_and_not_copied_again():
    gcs = FakeGcs(permanent={KEPT: _object()})

    code, (line,) = _run(gcs, _line())

    assert code == 0
    assert (line["outcome"], line["kept_uri"]) == ("already_present", KEPT_URI)
    assert gcs.rewrites == []


def test_a_second_run_finds_the_first_ones_copy():
    gcs = FakeGcs()
    _run(gcs, _line())

    code, (line,) = _run(gcs, _line())

    assert code == 0
    assert (line["outcome"], line["kept_uri"]) == ("already_present", KEPT_URI)
    assert len(gcs.rewrites) == 1


@pytest.mark.parametrize("apply", [True, False], ids=["apply", "dry-run"])
def test_other_bytes_at_the_key_are_a_write_conflict(apply):
    gcs = FakeGcs(permanent={KEPT: _object(b"something else")})

    code, (line,) = _run(gcs, _line(), apply=apply)

    assert code == 1
    assert (line["outcome"], line["kept_uri"]) == ("refused", None)
    assert line["reason"].startswith("write_conflict: ")
    assert gcs.rewrites == []


@pytest.mark.parametrize(
    ("source", "token"),
    [
        (None, "source_missing"),
        (_object(stamp=None), "source_stamp"),
        (_object(stamp=OTHER_SHA), "source_stamp"),
        (_object(md5_hash=None), "source_incomplete"),
        (_object(content_type=None), "source_incomplete"),
    ],
    ids=["missing", "no-stamp", "other-stamp", "no-md5", "no-type"],
)
@pytest.mark.parametrize("apply", [True, False], ids=["apply", "dry-run"])
def test_a_source_that_fails_its_check_is_never_copied(source, token, apply):
    gcs = FakeGcs(publication={} if source is None else {KEY: source})

    code, (line,) = _run(gcs, _line(), apply=apply)

    assert code == 1
    assert (line["content_fingerprint"], line["outcome"]) == (SHA, "refused")
    assert line["kept_uri"] is None
    assert line["reason"].startswith(f"{token}: ")
    assert gcs.rewrites == []


@pytest.mark.parametrize(
    "uri",
    [
        f"gs://some-other-bucket/{KEY}",
        f"gs://{PUBLICATION}-x/{KEY}",
        f"https://storage.googleapis.com/{PUBLICATION}/{KEY}",
        f"gs://{PUBLICATION}/media/full-{OTHER_SHA}.mp4",
        f"gs://{PUBLICATION}/media/full-{SHA}",
        f"gs://{PUBLICATION}/media/full-{SHA}.mp4/more",
        f"gs://{PUBLICATION}/{SHA}.mp4",
    ],
)
def test_a_uri_that_is_not_this_outputs_publication_object_is_refused(uri):
    gcs = FakeGcs()

    code, (line,) = _run(gcs, _line(uri=uri))

    assert code == 1
    assert line["outcome"] == "refused" and line["reason"].startswith("source_uri: ")
    assert gcs.rewrites == []


@pytest.mark.parametrize(
    "bad",
    [
        "not json",
        "[]",
        "{}",
        json.dumps({"content_fingerprint": SHA.upper(), "uri": "gs://a/b"}),
        json.dumps({"content_fingerprint": f"sha256:{SHA}", "uri": "gs://a/b"}),
        json.dumps({"content_fingerprint": SHA, "uri": None}),
    ],
)
def test_a_bad_line_is_refused_and_the_next_one_still_runs(bad):
    code, manifest = _run(FakeGcs(), bad, _line())

    assert code == 1
    assert [m["outcome"] for m in manifest] == ["refused", "copied"]
    assert manifest[0]["reason"].startswith("bad_line: ")
    assert manifest[0]["content_fingerprint"] is None


def test_blank_lines_are_skipped():
    """``psql`` can end its output with one."""
    code, manifest = _run(FakeGcs(), "", f"  {_line()}", "")

    assert code == 0
    assert [m["outcome"] for m in manifest] == ["copied"]


def test_no_input_is_a_mistake_not_an_empty_success():
    code, manifest = _run(FakeGcs(), "")

    assert (code, manifest) == (2, [])


@pytest.mark.parametrize(
    ("error", "token"),
    [
        (Coded(503), "transient"),
        (TimeoutError("read timed out"), "transient"),
        (Coded(403), "provider_disabled"),
        (Coded(400), "invalid_destination"),
    ],
)
def test_a_copy_that_fails_is_refused_with_its_reason(error, token):
    gcs = FakeGcs()
    gcs.rewrite_error = error

    code, (line,) = _run(gcs, _line())

    assert code == 1
    assert (line["outcome"], line["kept_uri"]) == ("refused", None)
    assert line["reason"].startswith(f"{token}: ")


@pytest.mark.parametrize(("status", "token"), [(503, "transient"), (403, "unreadable")])
@pytest.mark.parametrize("where", [(PUBLICATION, KEY), (PERMANENT, KEPT)], ids=["source", "kept"])
def test_an_unreadable_object_in_a_dry_run_is_refused(where, status, token):
    gcs = FakeGcs()
    gcs.read_errors[where] = Coded(status)

    code, (line,) = _run(gcs, _line(), apply=False)

    assert code == 1
    assert line["outcome"] == "refused" and line["reason"].startswith(f"{token}: ")


@pytest.mark.parametrize(
    "damage",
    [
        {"size": 1},
        {"md5_hash": "b3RoZXI="},
        {"metadata": None},
        {"metadata": {"co-content-sha256": OTHER_SHA}},
    ],
    ids=["size", "md5", "no-stamp", "other-stamp"],
)
def test_a_copy_that_reads_back_wrong_has_no_kept_uri(damage):
    """The object exists, but Archiver records only what was checked."""
    gcs = FakeGcs()
    gcs.after_rewrite = lambda stored: stored.__dict__.update(damage)

    code, (line,) = _run(gcs, _line())

    assert code == 1
    assert (line["outcome"], line["kept_uri"]) == ("refused", None)
    assert line["reason"].startswith("read_back: ")


def test_a_copy_that_cannot_be_read_back_has_no_kept_uri():
    gcs = FakeGcs()
    gcs.after_rewrite = lambda stored: gcs.read_errors.update({(PERMANENT, KEPT): Coded(503)})

    code, (line,) = _run(gcs, _line())

    assert code == 1
    assert (line["outcome"], line["kept_uri"]) == ("refused", None)


def test_an_object_already_there_without_a_stamp_is_accepted_and_said(capsys):
    """Its bytes are right by md5; a writer that can't update can't add the stamp."""
    gcs = FakeGcs(permanent={KEPT: _object(stamp=None)})

    code, (line,) = _run(gcs, _line())

    assert code == 0
    assert (line["outcome"], line["kept_uri"]) == ("already_present", KEPT_URI)
    assert '"unstamped": 1' in capsys.readouterr().err


def test_an_object_already_there_stamped_as_another_is_refused():
    gcs = FakeGcs(permanent={KEPT: _object(stamp=OTHER_SHA)})

    code, (line,) = _run(gcs, _line())

    assert code == 1
    assert (line["outcome"], line["kept_uri"]) == ("refused", None)


def test_apply_from_a_checkout_touches_nothing(monkeypatch, capsys):
    """#52: a branch must not write to a bucket nobody here can delete from."""
    monkeypatch.setattr(backfill, "checkout_refusal", lambda: "not a release")
    gcs = FakeGcs()

    code, manifest = _run(gcs, _line())

    assert (code, manifest) == (2, [])
    assert gcs.rewrites == []
    assert "not a release" in capsys.readouterr().err


def test_a_dry_run_is_allowed_from_a_checkout(monkeypatch):
    monkeypatch.setattr(backfill, "checkout_refusal", lambda: "not a release")

    code, (line,) = _run(FakeGcs(), _line(), apply=False)

    assert (code, line["outcome"]) == (0, "would_copy")


def test_the_summary_goes_to_stderr_and_stdout_is_only_the_manifest(capsys):
    second = b"an audio track"
    sha = hashlib.sha256(second).hexdigest()
    key = f"media/track-{sha}.m4a"
    gcs = FakeGcs(publication={KEY: _object(), key: _object(second, stamp=sha)})

    code = backfill.main(
        ["--publication-bucket", PUBLICATION, "--permanent-bucket", PERMANENT, "--apply"],
        client=gcs,
        stdin=io.StringIO(
            "\n".join([_line(), _line(sha, f"gs://{PUBLICATION}/{key}"), _line(OTHER_SHA)])
        ),
    )

    captured = capsys.readouterr()
    assert code == 1
    assert [json.loads(line)["outcome"] for line in captured.out.splitlines()] == [
        "copied",
        "copied",
        "refused",
    ]
    summary = json.loads(captured.err[captured.err.rindex("\n{") :])
    assert summary == {
        "apply": True,
        "copied": 2,
        "already_present": 0,
        "would_copy": 0,
        "refused": 1,
        "unstamped": 0,
        "bytes_copied": len(DATA) + len(second),
        "bytes_to_copy": 0,
    }
