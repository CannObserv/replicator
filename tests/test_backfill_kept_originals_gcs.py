"""The kept-originals backfill against GCS itself (#406), on the test buckets.

The fakes can't prove that a copy between two real buckets reads back with the source's
md5 and size, our stamp and the bucket's default class. Unique bytes per run, and both
objects deleted in the ``finally`` and asserted gone.
"""

import hashlib
import io
import json
import uuid

import pytest
from google.cloud import storage

from scripts import backfill_kept_originals as backfill

pytestmark = pytest.mark.gcs


def test_an_original_is_copied_read_back_and_found_again(
    gcs_blob_bucket, gcs_permanent_bucket, monkeypatch
):
    monkeypatch.setattr(backfill, "checkout_refusal", lambda: None)
    data = uuid.uuid4().bytes * 4096
    sha = hashlib.sha256(data).hexdigest()
    client = storage.Client()
    publication, permanent = client.bucket(gcs_blob_bucket), client.bucket(gcs_permanent_bucket)
    key, kept = f"media-backfill/full-{sha}.mp4", f"blobs/{sha}.bin"

    def run(*flags):
        out = io.StringIO()
        code = backfill.main(
            [
                "--publication-bucket",
                gcs_blob_bucket,
                "--permanent-bucket",
                gcs_permanent_bucket,
                *flags,
            ],
            stdin=io.StringIO(
                json.dumps({"content_fingerprint": sha, "uri": f"gs://{gcs_blob_bucket}/{key}"})
            ),
            stdout=out,
        )
        (line,) = out.getvalue().splitlines()
        return code, json.loads(line)

    try:
        source = publication.blob(key)
        source.metadata = {"co-content-sha256": sha}
        source.cache_control = "public, max-age=60"
        source.upload_from_string(data, content_type="video/mp4", if_generation_match=0)

        code, line = run()
        assert (code, line["outcome"], line["kept_uri"]) == (0, "would_copy", None)
        assert permanent.get_blob(kept) is None

        code, line = run("--apply")
        assert (code, line["outcome"]) == (0, "copied")
        assert line["kept_uri"] == f"gs://{gcs_permanent_bucket}/{kept}"
        stored = permanent.get_blob(kept)
        assert (stored.size, stored.md5_hash) == (len(data), line["md5"])
        assert stored.metadata == {"co-content-sha256": sha}
        assert stored.content_type == "video/mp4"
        assert stored.storage_class == "STANDARD"
        assert stored.cache_control is None

        code, line = run("--apply")
        assert (code, line["outcome"]) == (0, "already_present")
        assert permanent.get_blob(kept).generation == stored.generation
    finally:
        for bucket, name in ((publication, key), (permanent, kept)):
            if (blob := bucket.get_blob(name)) is not None:
                blob.delete()
        assert publication.get_blob(key) is None and permanent.get_blob(kept) is None
